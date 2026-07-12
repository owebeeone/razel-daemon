//! T18 acceptance — the bazel-UX proof: `razel build //x` finds the workspace daemon, LAUNCHES it from
//! razel's OWN executable if absent, drives the build, and leaves it warm. Two layers, both hang-proof:
//!
//!  * **thread-wrapper layer** (`cold_/warm_/no_marker_/stale_/autolaunch_*`) — a `System` double over the
//!    REAL `DarwinSystem` (real fs, real UDS, real serve loop, real build) whose ONLY fakes are `cwd` (→ the
//!    fixture root) and `spawn_detached` (→ an in-process serve THREAD it COUNTS, not a real process). The
//!    spawn counter is the airtight one-daemon sentinel: cold launches once, warm reuses (no second spawn),
//!    no-marker never spawns — observations a real detached process can't give cheaply. The two T18 mutants
//!    red exactly here.
//!  * **real-process layer** (`razel_binary_*`) — drives the ACTUAL built `razel` binary via `System::spawn`
//!    (the raw-OS wall bans std::process even in tests) across cold/warm/no-marker/stale, proving argv
//!    parsing + `current_exe` + real detached spawn end to end.
//!
//! MUTANTS (feature-gated in Cargo.toml; RED unfiltered + terminating under `--features <mutant>`):
//!   mutant_client_spawns_daemon_per_build     → warm_build_reuses_the_daemon
//!   mutant_autolaunch_absorbs_connect_failure → autolaunch_connect_failure_fails_closed

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use razel_comms::{serve_connection, Request, Transport, UdsTransport};
use razel_daemon::client::{run_client_build, ClientConfig};
use razel_daemon::BuildServer;
use razel_host::BuildSession;
use razel_os_api::{
    EnvMap, EnvName, ExitStatus, HostPath, Metadata, OsError, OsPathFragment, OsPathPolicy, OsValue,
    ProcessSpec, RawSymlinkTarget, System, UdsStream,
};
use razel_os_darwin::DarwinSystem;
use razel_wire_api::protocol::generated as gen;

// ──────────────── hang-proof harness (the socket_e2e twin) ────────────────
fn hang_proof_within<T: Send + 'static>(deadline: Duration, body: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(body());
    });
    match rx.recv_timeout(deadline) {
        Ok(v) => v,
        Err(RecvTimeoutError::Disconnected) => panic!("test body panicked (see the failure output above)"),
        Err(RecvTimeoutError::Timeout) => {
            panic!("hang-proof deadline exceeded ({deadline:?}): a blocking connect/serve never completed — RED, not a hang")
        }
    }
}

fn unique() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
}

// The `//hello:out.txt` write-action fixture (the build_slice/socket_e2e twin) + a MODULE.bazel marker so
// workspace discovery roots here (the minimal known-good bzlmod form — no external repos).
const HELLO_RULES: &[u8] = b"NumberInfo = provider(\"NumberInfo\", fields = [\"x\"])\n\
def _impl(ctx):\n\
\x20   out = ctx.actions.declare_file(\"out.txt\")\n\
\x20   ctx.actions.write(output = out, content = \"hello\\n\")\n\
\x20   return [NumberInfo(x = 1)]\n\
my_rule = rule(implementation = _impl, attrs = {})\n";
const HELLO_BUILD: &[u8] = b"load(\":rules.bzl\", \"my_rule\")\nmy_rule(name = \"out.txt\")\n";

fn write_workspace_fixture(sys: &dyn System, root: &str) {
    sys.write_atomic(&HostPath::new(format!("{root}/MODULE.bazel")), b"module(name = \"fixturews\", version = \"0.0.1\")\n").expect("MODULE.bazel");
    sys.write_atomic(&HostPath::new(format!("{root}/hello/rules.bzl")), HELLO_RULES).expect("rules.bzl");
    sys.write_atomic(&HostPath::new(format!("{root}/hello/BUILD.bazel")), HELLO_BUILD).expect("BUILD.bazel");
}

// ──────────────── the thread-wrapper System double ────────────────
// Delegates every real capability to `DarwinSystem` (real fs + UDS + serve + build), and fakes ONLY: cwd
// (→ the fixture root, so discovery roots here without chdir), current_exe (delegated — unused, since
// spawn_detached is overridden), and spawn_detached (→ an in-process serve THREAD it COUNTS).
struct LaunchWrapper {
    inner: Arc<DarwinSystem>,
    cwd: HostPath,
    spawn_count: Arc<AtomicUsize>,
    launch_broken: bool, // when true: COUNT the launch but do NOT serve (the fail-closed scenario)
}
impl LaunchWrapper {
    fn new(root: &str, launch_broken: bool) -> Arc<Self> {
        Arc::new(LaunchWrapper {
            inner: Arc::new(DarwinSystem),
            cwd: HostPath::new(root.to_string()),
            spawn_count: Arc::new(AtomicUsize::new(0)),
            launch_broken,
        })
    }
    fn spawns(&self) -> usize {
        self.spawn_count.load(Ordering::SeqCst)
    }
}
impl System for LaunchWrapper {
    // ── delegated real capabilities ──
    fn read(&self, p: &HostPath) -> Result<Vec<u8>, OsError> { self.inner.read(p) }
    fn write_atomic(&self, p: &HostPath, b: &[u8]) -> Result<(), OsError> { self.inner.write_atomic(p, b) }
    fn exists(&self, p: &HostPath) -> Result<bool, OsError> { self.inner.exists(p) }
    fn stat(&self, p: &HostPath) -> Result<Metadata, OsError> { self.inner.stat(p) }
    fn lstat(&self, p: &HostPath) -> Result<Metadata, OsError> { self.inner.lstat(p) }
    fn list_dir(&self, p: &HostPath) -> Result<Vec<OsPathFragment>, OsError> { self.inner.list_dir(p) }
    fn read_link(&self, p: &HostPath) -> Result<RawSymlinkTarget, OsError> { self.inner.read_link(p) }
    fn canonicalize(&self, p: &HostPath) -> Result<HostPath, OsError> { self.inner.canonicalize(p) }
    fn raw_env(&self, n: &EnvName) -> Option<OsValue> { self.inner.raw_env(n) }
    fn spawn(&self, s: &ProcessSpec) -> Result<ExitStatus, OsError> { self.inner.spawn(s) }
    fn path_policy(&self) -> &dyn OsPathPolicy { self.inner.path_policy() }
    fn create_dir_all(&self, p: &HostPath) -> Result<(), OsError> { self.inner.create_dir_all(p) }
    fn remove_file(&self, p: &HostPath) -> Result<(), OsError> { self.inner.remove_file(p) }
    fn remove_dir_all(&self, p: &HostPath) -> Result<(), OsError> { self.inner.remove_dir_all(p) }
    fn uds_connect(&self, p: &HostPath) -> Result<UdsStream, OsError> { self.inner.uds_connect(p) }
    fn stream_read(&self, s: &UdsStream, b: &mut [u8]) -> Result<usize, OsError> { self.inner.stream_read(s, b) }
    fn stream_write(&self, s: &UdsStream, b: &[u8]) -> Result<usize, OsError> { self.inner.stream_write(s, b) }
    fn stream_close(&self, s: &UdsStream) -> Result<(), OsError> { self.inner.stream_close(s) }

    // ── faked: cwd + current_exe ──
    fn cwd(&self) -> Result<HostPath, OsError> { Ok(self.cwd.clone()) }
    fn current_exe(&self) -> Result<HostPath, OsError> { self.inner.current_exe() }

    // ── faked: spawn_detached launches an IN-PROCESS serve thread (counted), never a real process ──
    fn spawn_detached(&self, spec: &ProcessSpec, _log: Option<&HostPath>) -> Result<u32, OsError> {
        self.spawn_count.fetch_add(1, Ordering::SeqCst);
        if self.launch_broken {
            return Ok(999); // the fail-closed scenario: a launch that never actually serves
        }
        // spec == ["serve", <sock>]; cwd == the workspace root — bind SYNCHRONOUSLY (so the client's retry
        // finds a listening socket) then serve in a background thread (loop-accept → warm reuse). The thread
        // is detached (leaked, reaped at process exit) — a test in-process stand-in for the detached daemon.
        let sock = HostPath::new(spec.args[1].clone());
        let root = spec.cwd.clone();
        let real: Arc<dyn System> = self.inner.clone();
        let session = Arc::new(BuildSession::new_write(real.clone(), root));
        let server = Arc::new(BuildServer::new(session)); // concrete Arc<BuildServer> (is_shutdown handle)
        let listener = real.uds_bind_listen(&sock)?; // EXCLUSIVE bind, done before we return
        thread::spawn(move || loop {
            match real.uds_accept(&listener) {
                Ok(stream) => {
                    let _ = serve_connection(real.clone(), stream, server.clone());
                    if server.is_shutdown() {
                        return;
                    }
                }
                Err(_) => return,
            }
        });
        Ok(4242)
    }
}

fn fast_cfg() -> ClientConfig {
    ClientConfig { retry_budget: Duration::from_secs(3), retry_interval: Duration::from_millis(10) }
}

// ──────────────── (a) COLD — no daemon → one launch, output emitted ────────────────
#[test]
fn cold_build_launches_one_daemon() {
    hang_proof_within(Duration::from_secs(10), || {
        let root = format!("/tmp/razel-t18-cold-{}", unique());
        write_workspace_fixture(&DarwinSystem, &root);
        let sys = LaunchWrapper::new(&root, false);

        let outcome = run_client_build(sys.clone(), "//hello:out.txt", fast_cfg()).expect("cold build succeeds");

        assert_eq!(sys.spawns(), 1, "cold build must launch EXACTLY one daemon");
        assert_eq!(outcome.exit_code, 0, "a successful build exits 0, got {outcome:?}");
        assert!(outcome.stdout.iter().any(|l| l.contains("hello/out.txt")), "built output on stdout: {outcome:?}");
        // The build really emitted the declared bytes to real disk, over a real UDS socket, via the launched daemon.
        let out = DarwinSystem.read(&HostPath::new(format!("{root}/hello/out.txt"))).expect("emitted output");
        assert_eq!(out, b"hello\n".to_vec());
        // The per-workspace socket + pid handle now exist under `<root>/.razel/`.
        assert!(DarwinSystem.exists(&HostPath::new(format!("{root}/.razel/daemon.sock"))).unwrap(), "socket under .razel/");
        assert!(DarwinSystem.exists(&HostPath::new(format!("{root}/.razel/daemon.pid"))).unwrap(), "pid handle under .razel/");
        let _ = DarwinSystem.remove_dir_all(&HostPath::new(root));
    });
}

// ──────────────── (b) WARM — second build reuses the SAME daemon (no second spawn) ────────────────
// RED under `mutant_client_spawns_daemon_per_build` (which always launches → spawns == 2).
#[test]
fn warm_build_reuses_the_daemon() {
    hang_proof_within(Duration::from_secs(10), || {
        let root = format!("/tmp/razel-t18-warm-{}", unique());
        write_workspace_fixture(&DarwinSystem, &root);
        let sys = LaunchWrapper::new(&root, false);

        let first = run_client_build(sys.clone(), "//hello:out.txt", fast_cfg()).expect("cold build");
        assert_eq!(first.exit_code, 0);
        assert_eq!(sys.spawns(), 1, "the first build launches the daemon");

        // WARM: the second build must find the running daemon and NOT launch a second one.
        let second = run_client_build(sys.clone(), "//hello:out.txt", fast_cfg()).expect("warm build");
        assert_eq!(second.exit_code, 0, "the warm build also succeeds");
        assert!(second.stdout.iter().any(|l| l.contains("hello/out.txt")), "warm build renders output too");
        assert_eq!(sys.spawns(), 1, "WARM REUSE: the second build must reuse the daemon, NOT spawn a second one");
        // The warm daemon is the SAME live engine/session → the incremental path (its 0-recompute behavior is
        // gated by the engine + external_roots suites; here we pin the one-daemon reuse that makes it warm).
        let _ = DarwinSystem.remove_dir_all(&HostPath::new(root));
    });
}

// ──────────────── (c) NO MARKER — typed refusal, NO daemon spawned ────────────────
#[test]
fn no_marker_refuses_without_spawn() {
    hang_proof_within(Duration::from_secs(10), || {
        // A fixture dir with hello/ but NO MODULE.bazel anywhere up-chain (deeply nested under /tmp).
        let base = format!("/tmp/razel-t18-nomarker-{}", unique());
        let root = format!("{base}/deep/sub");
        DarwinSystem.write_atomic(&HostPath::new(format!("{root}/hello/BUILD.bazel")), HELLO_BUILD).expect("BUILD");
        let sys = LaunchWrapper::new(&root, false);

        let result = run_client_build(sys.clone(), "//hello:out.txt", fast_cfg());
        assert!(result.is_err(), "no MODULE.bazel up-chain must be a typed refusal, got {result:?}");
        assert_eq!(sys.spawns(), 0, "a rootless refusal must NEVER launch a daemon");
        let _ = DarwinSystem.remove_dir_all(&HostPath::new(base));
    });
}

// ──────────────── (d) STALE SOCKET — a socket file with no listener → relaunch works ────────────────
#[test]
fn stale_socket_relaunches() {
    hang_proof_within(Duration::from_secs(10), || {
        let root = format!("/tmp/razel-t18-stale-{}", unique());
        write_workspace_fixture(&DarwinSystem, &root);
        // Pre-create `.razel/` and a STALE socket file (bind then drop the listener → the file persists,
        // nothing listens → the client's connect gets refused).
        DarwinSystem.create_dir_all(&HostPath::new(format!("{root}/.razel"))).expect(".razel");
        let sockpath = HostPath::new(format!("{root}/.razel/daemon.sock"));
        {
            let _l = DarwinSystem.uds_bind_listen(&sockpath).expect("bind stale");
        } // listener dropped here → socket file remains, no listener
        assert!(DarwinSystem.exists(&sockpath).unwrap(), "precondition: a stale socket file is present");

        let sys = LaunchWrapper::new(&root, false);
        let outcome = run_client_build(sys.clone(), "//hello:out.txt", fast_cfg()).expect("relaunch over the stale socket");
        assert_eq!(outcome.exit_code, 0, "the build succeeds after unlinking the stale socket and relaunching");
        assert_eq!(sys.spawns(), 1, "a stale socket triggers exactly one (re)launch");
        let out = DarwinSystem.read(&HostPath::new(format!("{root}/hello/out.txt"))).expect("emitted output");
        assert_eq!(out, b"hello\n".to_vec());
        let _ = DarwinSystem.remove_dir_all(&HostPath::new(root));
    });
}

// ──────────────── the fail-closed guard — a launch that never serves must NOT be absorbed ────────────────
// RED under `mutant_autolaunch_absorbs_connect_failure` (which turns the connect failure into a fake success).
#[test]
fn autolaunch_connect_failure_fails_closed() {
    hang_proof_within(Duration::from_secs(10), || {
        let root = format!("/tmp/razel-t18-failclosed-{}", unique());
        write_workspace_fixture(&DarwinSystem, &root);
        // `launch_broken`: spawn_detached COUNTS the launch but never binds/serves → the client's retry loop
        // exhausts its (short) budget and connect_or_launch must return a TYPED error, never a fake success.
        let sys = LaunchWrapper::new(&root, true);
        let short = ClientConfig { retry_budget: Duration::from_millis(250), retry_interval: Duration::from_millis(20) };

        let result = run_client_build(sys.clone(), "//hello:out.txt", short);
        assert!(sys.spawns() >= 1, "the launch was attempted");
        assert!(result.is_err(),
            "a daemon that never accepts must surface as a TYPED error (fail-closed), never a fake success: {result:?}");
        let _ = DarwinSystem.remove_dir_all(&HostPath::new(root));
    });
}

// ──────────────── real-process layer — the ACTUAL `razel` binary, end to end ────────────────
// Drives the built binary via System::spawn (the wall bans std::process even in tests): argv parsing +
// current_exe + real detached spawn, across cold / warm / no-marker / stale.
fn razel_env() -> EnvMap {
    let mut env = EnvMap::new();
    env.insert(EnvName("PATH".into()), OsValue("/usr/bin:/bin".into()));
    env
}
fn run_razel(sys: &dyn System, root: &str, verb_args: &[&str]) -> ExitStatus {
    let spec = ProcessSpec {
        program: HostPath::new(env!("CARGO_BIN_EXE_razel")),
        args: verb_args.iter().map(|s| s.to_string()).collect(),
        env: razel_env(),
        cwd: HostPath::new(root.to_string()),
    };
    sys.spawn(&spec).expect("spawn the razel binary")
}
fn shutdown_daemon(sys: Arc<dyn System>, sock: &str) {
    if let Ok(t) = UdsTransport::connect(sys, &HostPath::new(sock.to_string()), "razel-test-cleanup") {
        let _ = t.send(Request::Shutdown(gen::ShutdownRequest { drain: false }));
    }
}

/// The repo root: `CARGO_MANIFEST_DIR` is `<repo>/razel-daemon`; strip the last segment (pure string —
/// the socket_e2e `self_host_repo_root` twin).
fn repo_root() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    match manifest.rfind('/') {
        Some(i) => manifest[..i].to_string(),
        None => manifest.to_string(),
    }
}

/// Mach-O magic (the external_roots `is_macho` twin — mirror its acceptance assertion).
fn is_macho(b: &[u8]) -> bool {
    b.len() >= 4
        && matches!(
            [b[0], b[1], b[2], b[3]],
            [0xCF, 0xFA, 0xED, 0xFE] // MH_MAGIC_64 (arm64 / x86_64, LE)
                | [0xCE, 0xFA, 0xED, 0xFE] // MH_MAGIC (32-bit, LE)
                | [0xCA, 0xFE, 0xBA, 0xBE] // FAT_MAGIC (universal, BE)
                | [0xBF, 0xBA, 0xFE, 0xCA] // FAT_MAGIC_64 (LE variant)
        )
}

// ──────────────── T18b: THE OWNER'S RULING, END TO END — `razel build //razel-cli:razel_client_stub` ────────────────
// From THE REAL razel-dev workspace, the real `razel` binary self-hosts its own CLI stub target through a COLD
// autolaunched daemon (MODULE.bazel-composed session: @taut-shape external root + the //rules/rust:host_rust
// registered toolchain, REAL rustc actions via the local spawn strategy), then a WARM second run reuses the
// SAME daemon (pid unchanged — the incremental path; no wire recompute counters exist, so same-pid + success
// is the honest warm assertion). Skip-if-no-rustc like the other rust suites; wide bounded deadline.
#[test]
fn razel_binary_self_hosts_razel_cli_cold_then_warm() {
    hang_proof_within(Duration::from_secs(180), || {
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        if let Err(e) = razel_host::rust_toolchain::discover_rustc(sys.as_ref()) {
            eprintln!("SKIP self-host autolaunch: no rustc discoverable on this machine: {e:?}");
            return;
        }
        let repo = repo_root();
        let sock = format!("{repo}/.razel/daemon.sock");
        let pidfile = format!("{repo}/.razel/daemon.pid");
        let emitted = format!("{repo}/razel-cli/razel_client_stub");

        // Deterministic COLD start: stop any leftover workspace daemon (prior run), clear .razel/ and any
        // previously emitted binary. Best-effort — absence of all three is the normal case.
        shutdown_daemon(sys.clone(), &sock);
        thread::sleep(Duration::from_millis(300)); // let a live daemon observe the close + exit
        let _ = sys.remove_dir_all(&HostPath::new(format!("{repo}/.razel")));
        let _ = sys.remove_file(&HostPath::new(emitted.clone()));

        // (COLD) `razel build //razel-cli:razel_client_stub` from the real workspace root: autolaunch + real rustc.
        let status = run_razel(sys.as_ref(), &repo, &["build", "//razel-cli:razel_client_stub"]);
        assert_eq!(status.code, 0, "cold `razel build //razel-cli:razel_client_stub` exits 0 (the owner's ruling, verbatim)");
        let bin = sys.read(&HostPath::new(emitted.clone())).expect("the emitted razel-cli stub binary exists on disk");
        assert!(is_macho(&bin), "the emitted `razel-cli/razel_client_stub` is a real Mach-O executable (external_roots' assertion)");
        assert!(bin.len() > 4096, "the linked binary carries real code (non-trivial size)");
        let pid1 = sys.read(&HostPath::new(pidfile.clone())).expect("daemon pid handle written under .razel/");

        // (WARM) touch nothing; the second build reuses the SAME daemon and succeeds.
        let status2 = run_razel(sys.as_ref(), &repo, &["build", "//razel-cli:razel_client_stub"]);
        let pid2 = sys.read(&HostPath::new(pidfile.clone())).expect("pid handle still present");
        // Stop the daemon BEFORE the asserts (so a failure never leaks a live daemon in the real repo).
        shutdown_daemon(sys.clone(), &sock);
        assert_eq!(status2.code, 0, "warm `razel build //razel-cli:razel_client_stub` exits 0");
        assert_eq!(pid1, pid2, "WARM REUSE: the same daemon (pid unchanged) served the second self-host build");

        // Leave the real repo clean: the emitted binary + the .razel/ runtime dir (both untracked).
        thread::sleep(Duration::from_millis(300));
        let _ = sys.remove_file(&HostPath::new(emitted));
        let _ = sys.remove_dir_all(&HostPath::new(format!("{repo}/.razel")));
    });
}

#[test]
fn razel_binary_cold_warm_nomarker_stale_over_real_processes() {
    hang_proof_within(Duration::from_secs(40), || {
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);

        // (a) COLD — real `razel build` launches the real daemon and emits to real disk.
        let root = format!("/tmp/razel-t18-proc-cold-{}", unique());
        write_workspace_fixture(sys.as_ref(), &root);
        let sock = format!("{root}/.razel/daemon.sock");
        let pidfile = format!("{root}/.razel/daemon.pid");
        let status = run_razel(sys.as_ref(), &root, &["build", "//hello:out.txt"]);
        assert_eq!(status.code, 0, "cold `razel build` exits 0");
        assert_eq!(sys.read(&HostPath::new(format!("{root}/hello/out.txt"))).expect("output"), b"hello\n".to_vec());
        assert!(sys.exists(&HostPath::new(sock.clone())).unwrap(), "the daemon socket exists under .razel/");
        let pid1 = sys.read(&HostPath::new(pidfile.clone())).expect("pid handle written");

        // (b) WARM — a second `razel build` reuses the SAME daemon (the pid handle is unchanged).
        let status2 = run_razel(sys.as_ref(), &root, &["build", "//hello:out.txt"]);
        assert_eq!(status2.code, 0, "warm `razel build` exits 0");
        let pid2 = sys.read(&HostPath::new(pidfile.clone())).expect("pid handle still present");
        shutdown_daemon(sys.clone(), &sock); // stop the daemon BEFORE the assert (so a mutant failure can't leak it)
        assert_eq!(pid1, pid2, "WARM REUSE: the same daemon serves the second build (pid unchanged)");

        // (c) NO MARKER — from a dir with no MODULE.bazel up-chain: nonzero exit, NO daemon spawned.
        let bare = format!("/tmp/razel-t18-proc-nomarker-{}/x", unique());
        sys.create_dir_all(&HostPath::new(bare.clone())).expect("mkdir bare");
        let status3 = run_razel(sys.as_ref(), &bare, &["build", "//hello:out.txt"]);
        assert_ne!(status3.code, 0, "no-marker `razel build` refuses with a nonzero exit");
        assert!(!sys.exists(&HostPath::new(format!("{bare}/.razel/daemon.sock"))).unwrap(), "no daemon socket on refusal");

        // (d) STALE SOCKET — a leftover socket file with no listener → the client relaunches.
        let root2 = format!("/tmp/razel-t18-proc-stale-{}", unique());
        write_workspace_fixture(sys.as_ref(), &root2);
        sys.create_dir_all(&HostPath::new(format!("{root2}/.razel"))).expect(".razel");
        let sock2 = format!("{root2}/.razel/daemon.sock");
        {
            let _l = sys.uds_bind_listen(&HostPath::new(sock2.clone())).expect("bind stale");
        }
        let status4 = run_razel(sys.as_ref(), &root2, &["build", "//hello:out.txt"]);
        assert_eq!(status4.code, 0, "stale-socket `razel build` relaunches and exits 0");
        assert_eq!(sys.read(&HostPath::new(format!("{root2}/hello/out.txt"))).expect("output"), b"hello\n".to_vec());
        shutdown_daemon(sys.clone(), &sock2);

        let _ = sys.remove_dir_all(&HostPath::new(root));
        let _ = sys.remove_dir_all(&HostPath::new(root2));
    });
}
