//! THE socket proof of ruling (ii): `razel build //hello:out.txt` end-to-end over an ACTUAL UDS socket
//! (real `DarwinSystem`, real AF_UNIX accept/connect, real disk emit) through the full wall-respecting path:
//! `razel_cli::run_call` (CLIENT) → `UdsTransport` (hello→build→events, framed over `System` sockets) →
//! `serve_connection` → `BuildServer` (ROOT dispatch) → `BuildSession` (the engine) → emit to disk. No
//! in-memory-first staging — the socket is the primary transport, gated first (the V3 trap this closes).
//!
//! `uds_and_batch_equivalent` proves the SAME BuildRequest over UDS and the in-memory `--batch` transport
//! yields identical decoded events (REQ-COMMS-014/015) — one server, one build, two carriers.
//!
//! The fixture is written to a real temp workspace THROUGH the System seam (`write_atomic`) so this test
//! itself uses no raw std::fs (the raw-OS wall holds even here). Temp artifacts are left in /tmp (the seam
//! exposes no remove capability in v1) — harmless.
//!
//! HANG-PROOF: this binary shares razel-comms's blocking-send pattern (a blocking `timeout_ms: None`
//! drain inside `Transport::send`), so every test body runs under [`hang_proof`] — a broken Seal/
//! ProducerStop must surface as a terminating deadline failure, never a wedged test binary.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use razel_comms::{serve_connection, InMemoryTransport, Request, Server, Transport, UdsTransport};
use razel_daemon::BuildServer;
use razel_host::BuildSession;
use razel_os_api::{HostPath, System};
use razel_os_darwin::DarwinSystem;
use razel_wire_api::protocol::generated as gen;

// ──────────────── hang-proof harness (the razel-comms/tests/comms.rs twin) ────────────────

/// Deadline for one test body — generous (an engine-backed build completes in well under a second) but
/// bounded, so a wedged blocking read becomes a terminating RED instead of a hang.
const HANG_DEADLINE: Duration = Duration::from_secs(10);

/// Run the test body on a worker thread and require it to finish within [`HANG_DEADLINE`]. On timeout the
/// TEST thread panics (terminating failure); a worker panic (normal assertion failure) propagates as a
/// failure with its own message already printed. The parked worker leaks and is reaped at process exit.
fn hang_proof<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(body());
    });
    match rx.recv_timeout(HANG_DEADLINE) {
        Ok(v) => v,
        Err(RecvTimeoutError::Disconnected) => panic!("test body panicked (see the failure output above)"),
        Err(RecvTimeoutError::Timeout) => panic!(
            "hang-proof deadline exceeded ({HANG_DEADLINE:?}): a blocking read/send never completed \
             (a broken Seal/ProducerStop parks the shell's condvar forever) — failing RED instead of hanging"
        ),
    }
}

// The `//hello:out.txt` fixture — a real .bzl impl declaring a write-action producing hello/out.txt.
const HELLO_RULES: &[u8] = b"NumberInfo = provider(\"NumberInfo\", fields = [\"x\"])\n\
def _impl(ctx):\n\
\x20   write_file(output = \"hello/out.txt\", content = \"hello\\n\")\n\
\x20   return [NumberInfo(x = 1)]\n\
my_rule = rule(implementation = _impl, attrs = {})\n";
const HELLO_BUILD: &[u8] = b"load(\":rules.bzl\", \"my_rule\")\nmy_rule(name = \"out.txt\")\n";

fn unique() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
}

fn write_fixture(sys: &dyn System, root: &str) {
    sys.write_atomic(&HostPath::new(format!("{root}/hello/rules.bzl")), HELLO_RULES).expect("write rules.bzl");
    sys.write_atomic(&HostPath::new(format!("{root}/hello/BUILD.bazel")), HELLO_BUILD).expect("write BUILD.bazel");
}

fn build_req() -> Request {
    Request::Build(gen::BuildRequest { invocation_id: String::new(), args: vec!["//hello:out.txt".into()], cwd: String::new() })
}

/// Accept ONE connection on the listener and serve it until the client disconnects.
fn serve_one(sys: Arc<dyn System>, listener: razel_os_api::UdsListener, server: Arc<dyn Server>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let stream = sys.uds_accept(&listener).expect("accept");
        let _ = serve_connection(sys, stream, server);
    })
}

#[test]
fn socket_build_emits_output_over_real_uds() {
    hang_proof(|| {
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        let u = unique();
        let root = format!("/tmp/razel-e2e-{u}");
        let sock = format!("/tmp/razel-e2e-{u}.sock");
        write_fixture(sys.as_ref(), &root);

        let session = Arc::new(BuildSession::new_write(sys.clone(), HostPath::new(root.clone())));
        let server: Arc<dyn Server> = Arc::new(BuildServer::new(session));
        let listener = sys.uds_bind_listen(&HostPath::new(sock.clone())).expect("bind");
        let handle = serve_one(sys.clone(), listener, server);

        // Client over the REAL socket: connect + hello handshake, then `razel build //hello:out.txt`.
        let transport = UdsTransport::connect(sys.clone(), &HostPath::new(sock.clone()), "razel-cli-test")
            .expect("connect + hello");
        let lines = razel_cli::run_call(&transport, &["build".into(), "//hello:out.txt".into()]).expect("build call");

        // The emitted file exists on the REAL disk with EXACTLY the declared content (hello→build→events→emit).
        let out = sys.read(&HostPath::new(format!("{root}/hello/out.txt"))).expect("read emitted output");
        assert_eq!(out, b"hello\n".to_vec(), "the build wrote the declared content to real disk over UDS");
        assert_eq!(lines.len(), 1, "one output → one event line, got {lines:?}");
        assert!(lines[0].contains("hello/out.txt"), "the client rendered the built output: {:?}", lines[0]);

        drop(transport); // closes the socket → serve_connection ends
        handle.join().expect("server thread joins");
    });
}

// The `//genrule:out.txt` fixture — a real .bzl declaring a SPAWN action that runs a REAL subprocess
// (`/bin/sh -c '/bin/cat genrule/in.txt > genrule/out.txt'`), the mixed-strategy twin of the write-action
// `//hello` fixture above. Its input is a real source file, staged to a private exec root by the daemon's
// LocalSpawnStrategy, cat'd, collected, and emitted to disk.
const GENRULE_RULES: &[u8] = b"NumberInfo = provider(\"NumberInfo\", fields = [\"x\"])\n\
def _impl(ctx):\n\
\x20   declare_action(mnemonic = \"Genrule\", argv = [\"/bin/sh\", \"-c\", \"/bin/cat genrule/in.txt > genrule/out.txt\"], outputs = [\"genrule/out.txt\"], inputs = [\"genrule/in.txt\"])\n\
\x20   return [NumberInfo(x = 1)]\n\
my_rule = rule(implementation = _impl, attrs = {})\n";
const GENRULE_IN: &[u8] = b"genrule input carried over the socket\n";

fn write_genrule_fixture(sys: &dyn System, root: &str) {
    sys.write_atomic(&HostPath::new(format!("{root}/genrule/rules.bzl")), GENRULE_RULES).expect("write rules.bzl");
    sys.write_atomic(&HostPath::new(format!("{root}/genrule/BUILD.bazel")), b"load(\":rules.bzl\", \"my_rule\")\nmy_rule(name = \"out.txt\")\n").expect("write BUILD.bazel");
    sys.write_atomic(&HostPath::new(format!("{root}/genrule/in.txt")), GENRULE_IN).expect("write in.txt");
}

#[test]
fn socket_build_runs_real_subprocess_genrule() {
    hang_proof(|| {
        // THE socket twin of the real-execution proof: `razel build //genrule:out.txt` over an ACTUAL UDS
        // socket runs a REAL subprocess (the daemon's `BuildSession::new_local` → DispatchStrategy →
        // LocalSpawnStrategy over `DarwinSystem`) and emits the produced file to real disk.
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        let u = unique();
        let root = format!("/tmp/razel-genrule-e2e-{u}");
        let sock = format!("/tmp/razel-genrule-e2e-{u}.sock");
        write_genrule_fixture(sys.as_ref(), &root);

        // new_local wires the DISPATCHING strategy (write-actions → WriteStrategy; spawn-actions → the REAL
        // LocalSpawnStrategy) — the daemon never names a strategy, one injected seam (no daemon rewrite).
        let session = Arc::new(BuildSession::new_local(sys.clone(), HostPath::new(root.clone())));
        let server: Arc<dyn Server> = Arc::new(BuildServer::new(session));
        let listener = sys.uds_bind_listen(&HostPath::new(sock.clone())).expect("bind");
        let handle = serve_one(sys.clone(), listener, server);

        let transport = UdsTransport::connect(sys.clone(), &HostPath::new(sock.clone()), "razel-cli-test").expect("connect + hello");
        let lines = razel_cli::run_call(&transport, &["build".into(), "//genrule:out.txt".into()]).expect("build call");

        // The genrule's REAL subprocess produced the file on REAL disk with EXACTLY the expected content.
        let out = sys.read(&HostPath::new(format!("{root}/genrule/out.txt"))).expect("read emitted output");
        assert_eq!(out, GENRULE_IN.to_vec(),
            "the genrule ran a REAL subprocess over UDS (cat in > out) and emitted the produced bytes to disk");
        assert_eq!(lines.len(), 1, "one output → one event line, got {lines:?}");
        assert!(lines[0].contains("genrule/out.txt"), "the client rendered the built output: {:?}", lines[0]);

        drop(transport); // closes the socket → serve_connection ends
        handle.join().expect("server thread joins");
    });
}

#[test]
fn uds_and_batch_equivalent() {
    hang_proof(|| {
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        let u = unique();
        let root = format!("/tmp/razel-eq-{u}");
        let sock = format!("/tmp/razel-eq-{u}.sock");
        write_fixture(sys.as_ref(), &root);

        // ONE server, ONE build session — driven by BOTH transports (never a second build).
        let session = Arc::new(BuildSession::new_write(sys.clone(), HostPath::new(root.clone())));
        let server: Arc<dyn Server> = Arc::new(BuildServer::new(session));

        // (a) the in-memory `--batch` transport.
        let mem = InMemoryTransport::new(server.clone());
        let mem_events = mem.send(build_req()).expect("batch build");

        // (b) the UDS transport over a real socket.
        let listener = sys.uds_bind_listen(&HostPath::new(sock.clone())).expect("bind");
        let handle = serve_one(sys.clone(), listener, server.clone());
        let uds = UdsTransport::connect(sys.clone(), &HostPath::new(sock.clone()), "razel-cli-test").expect("connect + hello");
        let uds_events = uds.send(build_req()).expect("uds build");
        drop(uds);
        handle.join().expect("server thread joins");

        assert_eq!(mem_events, uds_events, "the same build over UDS and in-memory must decode to identical events");
    });
}
