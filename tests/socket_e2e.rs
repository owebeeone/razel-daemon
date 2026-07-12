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

/// Deadline for the RUST socket twin — real rustc compiles + links run inside it (wider than the
/// engine-only builds, still bounded).
const RUST_HANG_DEADLINE: Duration = Duration::from_secs(120);

/// Run the test body on a worker thread and require it to finish within [`HANG_DEADLINE`]. On timeout the
/// TEST thread panics (terminating failure); a worker panic (normal assertion failure) propagates as a
/// failure with its own message already printed. The parked worker leaks and is reaped at process exit.
fn hang_proof<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> T {
    hang_proof_within(HANG_DEADLINE, body)
}

fn hang_proof_within<T: Send + 'static>(deadline: Duration, body: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(body());
    });
    match rx.recv_timeout(deadline) {
        Ok(v) => v,
        Err(RecvTimeoutError::Disconnected) => panic!("test body panicked (see the failure output above)"),
        Err(RecvTimeoutError::Timeout) => panic!(
            "hang-proof deadline exceeded ({deadline:?}): a blocking read/send never completed \
             (a broken Seal/ProducerStop parks the shell's condvar forever) — failing RED instead of hanging"
        ),
    }
}

// The `//hello:out.txt` fixture — a real .bzl impl declaring a write-action producing hello/out.txt.
const HELLO_RULES: &[u8] = b"NumberInfo = provider(\"NumberInfo\", fields = [\"x\"])\n\
def _impl(ctx):\n\
\x20   out = ctx.actions.declare_file(\"out.txt\")\n\
\x20   ctx.actions.write(output = out, content = \"hello\\n\")\n\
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
\x20   ctx.actions.run(mnemonic = \"Genrule\", executable = \"/bin/sh\", arguments = [\"-c\", \"/bin/cat genrule/in.txt > genrule/out.txt\"], outputs = [\"genrule/out.txt\"], inputs = [\"genrule/in.txt\"])\n\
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

// The `//hello_rs:hello_bin` fixture — the RUST-RULES socket twin: a real cross-package ruleset
// (`rules/rust/rust.bzl`, loaded via the `//pkg:file.bzl` form), a `rust_library` compiled by REAL rustc
// into an rlib, and a `rust_binary` linking it via `--extern` (its dep rlib input resolved through the
// files-chaining map). The daemon session is `BuildSession::new_local_rust` — rustc discovered at the
// composition root, the "rust" toolchain registered, the session configuration set — no daemon rewrite.
const RUST_BZL: &str = r#"RustInfo = provider(
    doc = "Transitive rlib propagation for the hand-written rust ruleset.",
    fields = {"crate_name": "", "rlib": "", "transitive_rlibs": ""},
)

_RUST_ENV = {"PATH": "/usr/bin:/bin"}

def _compile(ctx, crate_type, out):
    tc = ctx.toolchains["//rules/rust:toolchain_type"]
    srcs = ctx.files.srcs
    if not srcs:
        fail("rust rule needs at least one src (crate root listed first): %s" % ctx.label)
    crate_root = srcs[0]
    extern_args = []
    dep_transitive = []
    for dep in ctx.attr.deps:
        info = dep[RustInfo]
        extern_args.append("--extern")
        extern_args.append("%s=%s" % (info.crate_name, info.rlib.path))
        dep_transitive.append(info.transitive_rlibs)
    dep_rlibs = depset(transitive = dep_transitive)
    lib_dir_args = []
    seen = {}
    for f in dep_rlibs.to_list():
        d = f.dirname
        if d not in seen:
            seen[d] = True
            lib_dir_args.append("-L")
            lib_dir_args.append("dependency=%s" % d)
    args = ctx.actions.args()
    args.add("--edition=2021")
    args.add("--crate-type=" + crate_type)
    args.add("--crate-name", ctx.label.name)
    args.add(crate_root.path)
    args.add("-o", out.path)
    args.add_all(extern_args)
    args.add_all(lib_dir_args)
    ctx.actions.run(
        executable = tc.rustc,
        arguments = [args],
        inputs = depset(direct = srcs, transitive = dep_transitive),
        outputs = [out],
        mnemonic = "Rustc",
        env = _RUST_ENV,
        use_default_shell_env = False,
    )

def _rust_library_impl(ctx):
    out = ctx.actions.declare_file("lib%s.rlib" % ctx.label.name)
    _compile(ctx, "rlib", out)
    transitive = depset(
        direct = [out],
        transitive = [dep[RustInfo].transitive_rlibs for dep in ctx.attr.deps],
    )
    return [
        DefaultInfo(files = depset([out])),
        RustInfo(crate_name = ctx.label.name, rlib = out, transitive_rlibs = transitive),
    ]

def _rust_binary_impl(ctx):
    out = ctx.actions.declare_file(ctx.label.name)
    _compile(ctx, "bin", out)
    return [DefaultInfo(files = depset([out]), executable = out)]

_ATTRS = {
    "srcs": attr.label_list(allow_files = [".rs"]),
    "deps": attr.label_list(providers = [RustInfo]),
}

rust_library = rule(implementation = _rust_library_impl, attrs = _ATTRS,
                    toolchains = ["//rules/rust:toolchain_type"])
rust_binary = rule(implementation = _rust_binary_impl, attrs = _ATTRS,
                   toolchains = ["//rules/rust:toolchain_type"], executable = True)
"#;

fn write_rust_fixture(sys: &dyn System, root: &str) {
    sys.write_atomic(&HostPath::new(format!("{root}/rules/rust/rust.bzl")), RUST_BZL.as_bytes())
        .expect("write rust.bzl");
    sys.write_atomic(
        &HostPath::new(format!("{root}/hello_rs/BUILD.bazel")),
        b"load(\"//rules/rust:rust.bzl\", \"rust_binary\", \"rust_library\")\n\
          rust_library(name = \"hello_lib\", srcs = [\"hello_lib.rs\"])\n\
          rust_binary(name = \"hello_bin\", srcs = [\"main.rs\"], deps = [\":hello_lib\"])\n",
    )
    .expect("write BUILD.bazel");
    sys.write_atomic(
        &HostPath::new(format!("{root}/hello_rs/hello_lib.rs")),
        b"pub fn greet() -> String {\n    \"hello over the socket\".to_string()\n}\n",
    )
    .expect("write hello_lib.rs");
    sys.write_atomic(
        &HostPath::new(format!("{root}/hello_rs/main.rs")),
        b"fn main() {\n    println!(\"{}\", hello_lib::greet());\n}\n",
    )
    .expect("write main.rs");
}

#[test]
fn socket_build_compiles_and_links_rust_over_uds() {
    hang_proof_within(RUST_HANG_DEADLINE, || {
        // THE rust-rules socket twin: `razel build //hello_rs:hello_bin` over an ACTUAL UDS socket compiles
        // the rlib and links the binary with REAL rustc subprocesses (daemon-side LocalSpawnStrategy), emits
        // the binary to real disk, and the test RUNS it via System::spawn — asserting its stdout file + exit.
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        if let Err(e) = razel_host::rust_toolchain::discover_rustc(sys.as_ref()) {
            eprintln!("SKIP socket rust twin: no rustc discoverable on this machine: {e:?}");
            return;
        }
        let u = unique();
        let root = format!("/tmp/razel-rust-e2e-{u}");
        let sock = format!("/tmp/razel-rust-e2e-{u}.sock");
        write_rust_fixture(sys.as_ref(), &root);

        let session = Arc::new(
            BuildSession::new_local_rust(sys.clone(), HostPath::new(root.clone()))
                .expect("rustc discovered + rust toolchain registered"),
        );
        let server: Arc<dyn Server> = Arc::new(BuildServer::new(session));
        let listener = sys.uds_bind_listen(&HostPath::new(sock.clone())).expect("bind");
        let handle = serve_one(sys.clone(), listener, server);

        let transport =
            UdsTransport::connect(sys.clone(), &HostPath::new(sock.clone()), "razel-cli-test").expect("connect + hello");
        let lines =
            razel_cli::run_call(&transport, &["build".into(), "//hello_rs:hello_bin".into()]).expect("build call");
        assert_eq!(lines.len(), 1, "one output → one event line, got {lines:?}");
        assert!(lines[0].contains("hello_rs/hello_bin"), "the client rendered the built binary: {:?}", lines[0]);

        // The emitted binary EXISTS on real disk; chmod it executable and RUN it (System::spawn — never
        // std::process), asserting the exit code and the stdout file carry the LIB's linked-in string.
        let spec = razel_os_api::ProcessSpec {
            program: HostPath::new("/bin/sh"),
            args: vec![
                "-c".into(),
                "/bin/chmod +x hello_rs/hello_bin && ./hello_rs/hello_bin > hello_rs/run_out.txt".into(),
            ],
            env: razel_os_api::EnvMap::new(),
            cwd: HostPath::new(root.clone()),
        };
        let status = sys.spawn(&spec).expect("run the built rust binary");
        assert_eq!(status.code, 0, "the rust binary built over the socket runs and exits zero");
        let out = sys.read(&HostPath::new(format!("{root}/hello_rs/run_out.txt"))).expect("read the run stdout file");
        assert_eq!(
            out,
            b"hello over the socket\n".to_vec(),
            "the binary prints the rust_library's string — compiled + --extern-linked over UDS"
        );

        drop(transport); // closes the socket → serve_connection ends
        handle.join().expect("server thread joins");
    });
}

// ──────────────── the SELF-HOST socket twin (rust-rules wave 2) ────────────────
// `razel build //razel-wire-cbor:razel_wire_cbor` over an ACTUAL UDS socket — razel building its OWN real
// crates (the deepest fully-in-workspace chain of razel-cli's closure: wire-cbor → wire-api → core) through
// the daemon. The fixture is a STAGED COPY of the real committed files (rules/rust/rust.bzl, per-crate
// BUILD.bazel, real srcs incl. the nested src/protocol/generated.rs module) so the emit lands in a private
// temp root, never in the repo. Composes wave 2 end-to-end: multi-file staging + transitive rlib
// propagation + the //pkg ruleset load + the rust toolchain — over the socket, no daemon rewrite.

/// The real committed files of the self-host chain (read from the repo, staged to the temp root).
const SELF_HOST_CHAIN_FILES: &[&str] = &[
    "rules/rust/rust.bzl",
    "razel-core/BUILD.bazel",
    "razel-core/src/lib.rs",
    "razel-core/src/mock.rs",
    "razel-wire-api/BUILD.bazel",
    "razel-wire-api/src/lib.rs",
    "razel-wire-api/src/cbor.rs",
    "razel-wire-api/src/protocol.rs",
    "razel-wire-api/src/protocol/generated.rs",
    "razel-wire-cbor/BUILD.bazel",
    "razel-wire-cbor/src/lib.rs",
];

/// The repo root: `CARGO_MANIFEST_DIR` is `<repo>/razel-daemon`; strip the last segment (pure string).
fn self_host_repo_root() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    match manifest.rfind('/') {
        Some(i) => manifest[..i].to_string(),
        None => manifest.to_string(),
    }
}

/// Stage the chain into `root` through the System seam (`write_atomic` materializes the nested dirs).
fn stage_self_host_chain(sys: &dyn System, root: &str) {
    let repo = self_host_repo_root();
    for rel in SELF_HOST_CHAIN_FILES {
        let bytes = sys
            .read(&HostPath::new(format!("{repo}/{rel}")))
            .unwrap_or_else(|e| panic!("read repo file {rel}: {e:?}"));
        sys.write_atomic(&HostPath::new(format!("{root}/{rel}")), &bytes)
            .unwrap_or_else(|e| panic!("stage {rel}: {e:?}"));
    }
}

#[test]
fn socket_build_self_hosts_wire_cbor_chain_over_uds() {
    hang_proof_within(RUST_HANG_DEADLINE, || {
        // THE self-host socket twin: three REAL rustc compiles of razel's OWN crates, driven end-to-end
        // through razel_cli::run_call → UDS → BuildServer → BuildSession::new_local_rust, the headline
        // in-workspace target's rlib emitted to real disk (ar magic asserted).
        let sys: Arc<dyn System> = Arc::new(DarwinSystem);
        if let Err(e) = razel_host::rust_toolchain::discover_rustc(sys.as_ref()) {
            eprintln!("SKIP self-host socket twin: no rustc discoverable on this machine: {e:?}");
            return;
        }
        let u = unique();
        let root = format!("/tmp/razel-selfhost-e2e-{u}");
        let sock = format!("/tmp/razel-selfhost-e2e-{u}.sock");
        stage_self_host_chain(sys.as_ref(), &root);

        let session = Arc::new(
            BuildSession::new_local_rust(sys.clone(), HostPath::new(root.clone()))
                .expect("rustc discovered + rust toolchain registered"),
        );
        let server: Arc<dyn Server> = Arc::new(BuildServer::new(session));
        let listener = sys.uds_bind_listen(&HostPath::new(sock.clone())).expect("bind");
        let handle = serve_one(sys.clone(), listener, server);

        let transport =
            UdsTransport::connect(sys.clone(), &HostPath::new(sock.clone()), "razel-cli-test").expect("connect + hello");
        let lines = razel_cli::run_call(&transport, &["build".into(), "//razel-wire-cbor:razel_wire_cbor".into()])
            .expect("build call");
        assert_eq!(lines.len(), 1, "one default output (the target's own rlib) → one event line, got {lines:?}");
        assert!(
            lines[0].contains("razel-wire-cbor/librazel_wire_cbor.rlib"),
            "the client rendered the self-hosted rlib: {:?}",
            lines[0]
        );

        // The emitted rlib on REAL disk is REAL rustc output (ar magic) — razel compiled its own codec impl
        // (and, upstream of it, its own wire-api and core) over the socket.
        let rlib = sys
            .read(&HostPath::new(format!("{root}/razel-wire-cbor/librazel_wire_cbor.rlib")))
            .expect("read the emitted self-host rlib");
        assert!(rlib.starts_with(b"!<arch>"), "the emitted self-host rlib is a real ar archive");

        drop(transport); // closes the socket → serve_connection ends
        handle.join().expect("server thread joins");
        let _ = sys.remove_dir_all(&HostPath::new(root));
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
