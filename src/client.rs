//! `razel-daemon::client` — the `razel build <pattern>` connect-or-launch path (T18): the bazel-UX driver.
//!
//! `razel build //x` behaves like `bazel build //x` — it finds the workspace daemon over its per-workspace
//! UDS socket, LAUNCHES the daemon from razel's OWN executable if absent (`razel serve <sock>`, detached),
//! forwards the build over the socket, renders the result, and leaves the daemon RUNNING for the next warm
//! (incremental) invocation. All of it rides the `System` seam — no raw OS here (the wall bans std::* OS
//! access outside razel-os-darwin); the launch/spawn/socket-path logic lives HERE in the composition root,
//! never in `razel-cli` (whose transport-injected purity + pinned closure the CLIENT_CLOSURE wall protects).
//!
//! Socket-path convention (T18 — the comms lockdown pins none; recorded as a lockdown amendment): the
//! per-workspace `<root>/.razel/daemon.sock`, so two workspaces never share a daemon. `.razel/` also holds
//! the detached daemon's log (`daemon.log`) and its pid (`daemon.pid`, the honest one-daemon handle).

use std::sync::Arc;
use std::time::{Duration, Instant};

use razel_comms::{Event, Transport, UdsTransport};
use razel_os_api::{EnvMap, EnvName, HostPath, OsError, OsPathFragment, OsValue, ProcessSpec, System};
use razel_wire_api::protocol::generated as gen;

/// The per-workspace daemon runtime directory + its files (under the discovered workspace root).
pub const RUNTIME_DIR: &str = ".razel";
pub const SOCKET_NAME: &str = "daemon.sock";
pub const LOG_NAME: &str = "daemon.log";
pub const PID_NAME: &str = "daemon.pid";

/// Client-side retry policy for waiting on a just-launched daemon to accept a connection. BOUNDED — a
/// daemon that never comes up is a typed error, NEVER a hang (hang-proof discipline). Tests pass a short
/// budget; production uses the [`Default`] (5s).
#[derive(Clone, Copy, Debug)]
pub struct ClientConfig {
    pub retry_budget: Duration,
    pub retry_interval: Duration,
}
impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig { retry_budget: Duration::from_secs(5), retry_interval: Duration::from_millis(25) }
    }
}

/// The rendered outcome of a client build: stdout lines (built outputs), stderr lines (progress/errors),
/// and the process exit code (0 == success, nonzero == a build failure rode a terminal error event).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuildOutcome {
    pub stdout: Vec<String>,
    pub stderr: Vec<String>,
    pub exit_code: i32,
}

fn frag(s: &str) -> OsPathFragment {
    OsPathFragment::new_unchecked(s)
}

/// `razel build <pattern>` — the whole bazel-UX path over the `System` seam:
///  1. discover the workspace root from cwd exactly as the daemon does (no `MODULE.bazel` up-chain → a typed
///     refusal, NO spawn);
///  2. ensure `<root>/.razel/`; compute the per-workspace socket + log + pid paths;
///  3. connect-or-launch (see [`connect_or_launch`]);
///  4. drive the build over the socket via the razel-cli lib client path (parse → send → render), mapping
///     the terminal event to the exit code.
/// The daemon is left RUNNING (warm) for the next invocation.
pub fn run_client_build(sys: Arc<dyn System>, pattern: &str, cfg: ClientConfig) -> Result<BuildOutcome, String> {
    // 1. discover the workspace root — fail-closed, and NO spawn on refusal (Bazel's "only from within a
    //    workspace"). The typed error is rendered by the caller; no daemon is ever launched rootlessly.
    let start = sys.cwd().map_err(|e| format!("razel: cannot read the working directory: {e:?}"))?;
    let root = razel_host::discover_workspace_root(sys.as_ref(), &start)
        .map_err(|e| format!("razel: {e:?} (a razel build is only supported from within a workspace)"))?;

    // 2. the per-workspace runtime dir + its files (created under the discovered root).
    let runtime = root.join(&frag(RUNTIME_DIR));
    sys.create_dir_all(&runtime).map_err(|e| format!("razel: cannot create {}: {e:?}", runtime.as_str()))?;
    let sock = runtime.join(&frag(SOCKET_NAME));
    let log = runtime.join(&frag(LOG_NAME));
    let pid = runtime.join(&frag(PID_NAME));

    // 3. connect-or-launch. A post-spawn connect failure is a TYPED error (fail-closed) — never absorbed.
    let transport = match connect_or_launch(sys.clone(), &root, &sock, &log, &pid, cfg) {
        Ok(t) => t,
        Err(e) => {
            // MUTANT `mutant_autolaunch_absorbs_connect_failure`: ABSORB a connect failure into a fake
            // successful (empty) build instead of surfacing the typed error — the exact fail-closed breach
            // the (d)-adjacent guard pins. `autolaunch_connect_failure_fails_closed` must go RED. Never
            // enable in a real build.
            #[cfg(feature = "mutant_autolaunch_absorbs_connect_failure")]
            {
                let _ = e;
                return Ok(BuildOutcome { exit_code: 0, ..Default::default() });
            }
            #[cfg(not(feature = "mutant_autolaunch_absorbs_connect_failure"))]
            return Err(e);
        }
    };

    // 4. drive the build over the socket via the razel-cli lib client path (parse → send → render). The
    //    root composes parse_request + render_event itself (not `run_call`) so it can read the TYPED
    //    terminal event for the exit code — same client path socket_e2e exercises, transport-blind.
    let args = ["build".to_string(), pattern.to_string()];
    let req = razel_cli::parse_request(&args).map_err(|e| format!("razel: {e:?}"))?;
    let events = transport.send(req).map_err(|e| format!("razel: build call failed: {e:?}"))?;
    Ok(render_outcome(&events))
}

/// Find the running daemon, else launch it from razel's OWN image and wait (bounded) for it to accept.
///  * connect-first (the WARM path): a daemon already listening on `sock` → reuse it, NO spawn;
///  * else stale-socket cleanup (a socket file with no listener — daemon killed) → unlink, fail-closed;
///  * launch `razel serve <sock>` from `current_exe`, DETACHED (outlives this client, stdio → the log);
///  * retry-connect under `cfg.retry_budget` — expiry is a TYPED error, never a hang; a post-launch success
///    records the daemon pid (best-effort — humans can `kill $(cat .razel/daemon.pid)`).
/// Race safety: two clients may both launch; the loser's `serve` fails the EXCLUSIVE bind (address-in-use)
/// and exits cleanly, both clients connecting to the winner — the retry loop makes the race benign.
fn connect_or_launch(
    sys: Arc<dyn System>,
    root: &HostPath,
    sock: &HostPath,
    log: &HostPath,
    pid_path: &HostPath,
    cfg: ClientConfig,
) -> Result<UdsTransport, String> {
    // connect-first (the warm path). Compiled OUT under the mutant so the client ALWAYS launches.
    // MUTANT `mutant_client_spawns_daemon_per_build`: skipping this connect-first path means a second
    // `razel build` spawns a second daemon instead of reusing the warm one — the one-daemon property breaks.
    // `warm_build_reuses_the_daemon` must go RED. Never enable in a real build.
    #[cfg(not(feature = "mutant_client_spawns_daemon_per_build"))]
    if let Ok(t) = UdsTransport::connect(sys.clone(), sock, "razel") {
        return Ok(t);
    }

    // stale socket (a leftover file with no listener): unlink before launching, fail-closed on any error
    // other than it having already vanished — the daemon binds EXCLUSIVELY, so the path must be clear.
    if sys.exists(sock).map_err(|e| format!("razel: cannot probe {}: {e:?}", sock.as_str()))? {
        match sys.remove_file(sock) {
            Ok(()) => {}
            Err(OsError::NotFound { .. }) => {} // raced away between exists and remove — fine
            Err(e) => return Err(format!("razel: cannot clear the stale socket {}: {e:?}", sock.as_str())),
        }
    }

    // launch `razel serve <sock>` from razel's OWN image, DETACHED.
    let exe = sys.current_exe().map_err(|e| format!("razel: cannot resolve the razel executable: {e:?}"))?;
    let spec = ProcessSpec {
        program: exe,
        args: vec!["serve".to_string(), sock.as_str().to_string()],
        env: daemon_env(),
        cwd: root.clone(),
    };
    let pid = sys
        .spawn_detached(&spec, Some(log))
        .map_err(|e| format!("razel: cannot launch the daemon: {e:?}"))?;

    // retry-connect under a bounded deadline — a daemon that never accepts is a TYPED error, never a hang.
    let deadline = Instant::now() + cfg.retry_budget;
    loop {
        match UdsTransport::connect(sys.clone(), sock, "razel") {
            Ok(t) => {
                let _ = sys.write_atomic(pid_path, format!("{pid}\n").as_bytes()); // best-effort pid handle
                return Ok(t);
            }
            Err(e) => {
                if Instant::now() >= deadline {
                    // The daemon may have refused at STARTUP (e.g. a MODULE.bazel-registered toolchain that
                    // does not resolve — the composition is resolve-at-startup): its crisp typed reason is
                    // in the log — name it, so the failure is diagnosable from the client alone.
                    return Err(format!(
                        "razel: launched the daemon (pid {pid}) but it did not accept a connection within \
                         {:?}: {e:?} (see {} for the daemon's startup error)",
                        cfg.retry_budget,
                        log.as_str()
                    ));
                }
                std::thread::sleep(cfg.retry_interval);
            }
        }
    }
}

/// The minimal EXACT environment the detached daemon runs with (exact-env discipline — no host inherit).
/// The write-strategy daemon spawns no subprocess of its own, so this is just a defensive `PATH`.
fn daemon_env() -> EnvMap {
    let mut env = EnvMap::new();
    env.insert(EnvName("PATH".into()), OsValue("/usr/bin:/bin".into()));
    env
}

/// Split the rendered events into stdout (successful build outputs) / stderr (progress + errors) and the
/// exit code. A terminal error event, or a `Result` with `success == false`, is a nonzero exit.
fn render_outcome(events: &[Event]) -> BuildOutcome {
    let mut out = BuildOutcome::default();
    let mut failed = false;
    for ev in events {
        let lines = razel_cli::render_event(ev);
        if is_successful_result(ev) {
            out.stdout.extend(lines);
        } else {
            out.stderr.extend(lines);
        }
        if is_failure(ev) {
            failed = true;
        }
    }
    out.exit_code = if failed { 1 } else { 0 };
    out
}

/// A successful build result (its built outputs go to stdout, like `bazel`'s output listing).
fn is_successful_result(ev: &Event) -> bool {
    matches!(ev, Event::Stream(s)
        if matches!(s.kind, gen::EventKind::Result) && s.result.as_ref().map(|r| r.success).unwrap_or(false))
}

/// A terminal failure — a protocol error, a diagnostic error event, or a failed result (exit nonzero).
fn is_failure(ev: &Event) -> bool {
    match ev {
        Event::Error(_) => true,
        Event::Stream(s) => matches!(s.kind, gen::EventKind::Error)
            || (matches!(s.kind, gen::EventKind::Result) && !s.result.as_ref().map(|r| r.success).unwrap_or(true)),
        _ => false,
    }
}
