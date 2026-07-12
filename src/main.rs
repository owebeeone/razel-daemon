//! `razel` — the shipped ONE binary (client AND daemon, multi-call, the ratified daemon-rooted shape,
//! lockdown ruling ii). Like `bazel`: `razel build //x` finds the workspace daemon over its per-workspace
//! UDS socket, LAUNCHES the daemon from its OWN executable if absent, forwards the build, streams the
//! result, exits with the build's code, and leaves the daemon running for the next warm invocation.
//!
//! It is the ONE place impls are injected: it constructs `DarwinSystem`, reads its command line via
//! `System::args()` (the sanctioned argv capability — the raw-OS wall bans `std::env` here), and either
//! drives the protocol AS A CLIENT (`build` — the T18 connect-or-launch path in `razel_daemon::client`) or
//! serves it (`serve` over a real UDS socket / `batch` over the in-memory embedded server). `razel-cli` is
//! linked AS A LIBRARY and handed the transport; it never constructs a transport or a System, so the
//! CLIENT_CLOSURE holds and there is never a second build.

use std::sync::Arc;

use razel_comms::{serve_connection, CommsError};
use razel_daemon::client::{run_client_build, ClientConfig};
use razel_daemon::BuildServer;
use razel_host::BuildSession;
use razel_os_api::{HostPath, System};
use razel_os_darwin::DarwinSystem;

/// A fatal error rendered as its own clean message. `main() -> Result<(), Fatal>` yields exit code 1 on
/// `Err` WITHOUT naming `std::process` (banned outside razel-os-darwin) — Rust's `Termination` maps it. The
/// `Debug` impl prints just the message (the runtime prefixes one `Error: `), Bazel-style.
struct Fatal(String);
impl std::fmt::Debug for Fatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

fn main() -> Result<(), Fatal> {
    // Impl injection at the root: the engine + the OS enter the process graph HERE and only here.
    let sys: Arc<dyn System> = Arc::new(DarwinSystem);
    let args = sys.args(); // argv via the System seam — never std::env (the wall-forced gap, now sanctioned)

    match args.get(1).map(String::as_str) {
        // The bazel-UX client verb: `razel build <pattern>` — connect-or-launch, then drive the build.
        Some("build") => build_client(sys, &args),
        // Serve the protocol over a real UDS socket (the daemon the client launches). Socket path is
        // REQUIRED — the old hardcoded `/tmp/razel.sock` default is gone (per-workspace isolation).
        Some("serve") => match args.get(2) {
            Some(sock) => {
                serve(sys, sock);
                Ok(())
            }
            None => Err(Fatal("razel: `serve` requires a socket path: razel serve <sock>".to_string())),
        },
        // Run one build in-process (the ratified `--batch` shape) — no socket, no daemon.
        Some("batch") => {
            let rest: Vec<String> = args.iter().skip(2).cloned().collect(); // e.g. ["build", "//hello:out.txt"]
            batch(sys, &rest);
            Ok(())
        }
        _ => {
            usage();
            Ok(())
        }
    }
}

fn usage() {
    println!("razel — a Bazel-compatible build tool (one binary: client + daemon)");
    println!("usage:");
    println!("  razel build <pattern>    # build a target (launches the workspace daemon if needed)");
    println!("  razel serve <sock>       # serve the protocol over a UDS socket (the daemon)");
    println!("  razel batch build <pat>  # run one build in-process (no daemon; the --batch shape)");
}

/// `razel build <pattern>` — the connect-or-launch client path. Exactly one target pattern (v1), matching
/// `razel-cli::parse_request` arity. Streams progress/errors to stderr, built outputs to stdout, and exits
/// with the build's outcome (0 == success; a build failure or a fatal client error is exit 1).
fn build_client(sys: Arc<dyn System>, args: &[String]) -> Result<(), Fatal> {
    let pattern = match args.get(2) {
        Some(p) => p,
        None => return Err(Fatal("razel: `build` requires exactly one target pattern: razel build <pattern>".to_string())),
    };
    if args.len() > 3 {
        return Err(Fatal(format!("razel: build expects exactly one target pattern, got {}", args.len() - 2)));
    }
    let outcome = run_client_build(sys, pattern, ClientConfig::default()).map_err(Fatal)?;
    for line in &outcome.stdout {
        println!("{line}");
    }
    if outcome.exit_code == 0 {
        for line in &outcome.stderr {
            eprintln!("{line}"); // progress/diagnostics (none in the v1 write slice)
        }
        Ok(())
    } else {
        // A build failure: the stderr lines ARE the error detail — surface them as the fatal message so the
        // process exits 1 with one clean report (no duplicate print).
        Err(Fatal(outcome.stderr.join("\n")))
    }
}

/// A build session rooted at the discovered WORKSPACE ROOT (T17 Phase B2), composed ENTIRELY from the
/// workspace MODULE.bazel (T18b — the D6 single-declaration-surface path, `new_local_rust_from_module`):
/// external source roots (`new_local_repository`) AND registered toolchains (`register_toolchains`,
/// resolved THROUGH THE GRAPH at startup) both come from the same file real Bazel reads, and the strategy
/// is the DISPATCHING one (write-actions → WriteStrategy — the //hello slice keeps working; spawn-actions →
/// the REAL LocalSpawnStrategy), so `razel build //razel-cli:razel` runs real rustc end-to-end.
///
/// The root is DISCOVERED the way Bazel does it: from `System::cwd()` (the client launches `serve` with
/// cwd == the workspace root), walk UP to the nearest `MODULE.bazel`. Fail-closed shapes:
///  * no marker → typed error, the daemon refuses to serve rootlessly;
///  * a MODULE.bazel-registered toolchain that does not RESOLVE (missing target/impl/ToolchainInfo) → a
///    typed error AT STARTUP naming the label (resolve-at-startup is the constructor's shape);
///  * a resolved toolchain whose rustc path does not EXIST → composition succeeds (the path is data);
///    the failing rust ACTION surfaces a typed SpawnFailed at demand time — write actions keep working.
/// Returned as a display `String` so the daemon keeps its dep surface (razel-host owns the typed error).
fn workspace_session(sys: Arc<dyn System>) -> Result<Arc<BuildSession>, String> {
    let start = sys.cwd().map_err(|e| format!("cannot read the working directory via the System seam: {e:?}"))?;
    let root = razel_host::discover_workspace_root(sys.as_ref(), &start).map_err(|e| format!("{e:?}"))?;
    BuildSession::new_local_rust_from_module(sys, root)
        .map(Arc::new)
        .map_err(|e| format!("cannot compose the workspace session from MODULE.bazel: {e:?}"))
}

/// The `--batch` path: an in-memory transport over the SAME server dispatch, driven by cli-as-library.
fn batch(sys: Arc<dyn System>, args: &[String]) {
    let session = match workspace_session(sys) {
        Ok(session) => session,
        Err(e) => {
            eprintln!("razel: {e}");
            return;
        }
    };
    let transport = razel_daemon::build_transport(session);
    match razel_cli::run_call(&transport, args) {
        Ok(lines) => {
            for line in lines {
                println!("{line}");
            }
        }
        Err(e) => eprintln!("razel: call failed (typed, fail-closed): {e:?}"),
    }
}

/// The primary path: serve the protocol over a real UDS socket, one connection at a time, the daemon
/// persisting across connections (warm, incremental). A `shutdown` request latches the server and the loop
/// exits after that connection. The bind is EXCLUSIVE — a race-losing daemon exits cleanly here (never a
/// panic), the client's retry loop connecting to the winner.
fn serve(sys: Arc<dyn System>, sock: &str) {
    let session = match workspace_session(sys.clone()) {
        Ok(session) => session,
        Err(e) => {
            eprintln!("razel: {e}");
            return;
        }
    };
    let server = Arc::new(BuildServer::new(session));
    let listener = match sys.uds_bind_listen(&HostPath::new(sock.to_string())) {
        Ok(listener) => listener,
        Err(e) => {
            // EXCLUSIVE bind lost the race (another daemon already serves this workspace) → exit cleanly.
            eprintln!("razel: bind {sock} failed (a daemon may already be serving this workspace): {e:?}");
            return;
        }
    };
    println!("razel: serving on {sock}");
    loop {
        match sys.uds_accept(&listener) {
            Ok(stream) => {
                if let Err(e) = serve_connection(sys.clone(), stream, server.clone()) {
                    if !matches!(e, CommsError::Closed) {
                        eprintln!("razel: connection error: {e:?}");
                    }
                }
                if server.is_shutdown() {
                    println!("razel: shutdown requested — daemon exiting");
                    return;
                }
            }
            Err(e) => {
                eprintln!("razel: accept failed: {e:?}");
                return;
            }
        }
    }
}
