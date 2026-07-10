//! The `build` verb end-to-end (BAR-FIRST-SLICE execution leg): `razel build //hello:out.txt` produces a
//! real file `hello/out.txt` containing the declared content — driven through the FULL wall-respecting
//! path: `razel_cli::run_call` (CLIENT) → `razel_comms::Transport` → `razel_daemon::build_transport`
//! (ROOT) → `razel_host::BuildSession` (the engine: CT → ARTIFACT → ACTION → WriteStrategy → digests) →
//! emit the outputs to disk via `System::write_atomic`. No hand bridge, no fabricated output.
//!
//! This is the durable proof of the slice: the shipped bin cannot yet take argv (raw-OS wall) nor source a
//! `System`, so the client→transport→daemon→host path is exercised here instead (Wall Lockdown §5 item 4).
//! The recording `System` below is a TEST fixture (dev-dep on razel-os-api) whose `write_atomic` records the
//! emit into the same file map, so a subsequent `read` sees it and the test can assert the bytes on disk.

use razel_os_api::{
    EnvName, ExitStatus, FileKind, HostPath, Metadata, OsError, OsPathFragment, OsPathPolicy, OsValue,
    ProcessSpec, RawSymlinkTarget, System,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// ──────────────── a mutable in-memory System whose write_atomic RECORDS (so the emit is observable) ────────────────
struct TestPolicy;
impl OsPathPolicy for TestPolicy {
    fn canonicalize_alias(&self, p: &HostPath) -> HostPath { p.clone() }
    fn normalize_fragment(&self, raw: &str) -> Result<OsPathFragment, OsError> {
        if raw.contains('/') || raw.contains("..") {
            return Err(OsError::Invalid { what: "fragment".into(), detail: raw.into() });
        }
        Ok(OsPathFragment::new_unchecked(raw))
    }
}

/// Reads serve the source tree; `write_atomic` records the emitted bytes (bumping a fake clock + a write
/// counter) into the SAME map, so the build's output is observable exactly as a real filesystem would show.
struct RecordingFs {
    files: Mutex<HashMap<String, (Vec<u8>, i128)>>, // host path -> (content, mtime_nanos)
    tick: Mutex<i128>,
    policy: TestPolicy,
}
impl RecordingFs {
    fn new() -> Self {
        Self { files: Mutex::new(HashMap::new()), tick: Mutex::new(1), policy: TestPolicy }
    }
    fn set(&self, path: &str, content: &[u8], mtime: i128) {
        self.files.lock().unwrap().insert(path.into(), (content.to_vec(), mtime));
    }
    fn get(&self, path: &str) -> Option<Vec<u8>> {
        self.files.lock().unwrap().get(path).map(|(c, _)| c.clone())
    }
}
impl System for RecordingFs {
    fn read(&self, p: &HostPath) -> Result<Vec<u8>, OsError> {
        self.files.lock().unwrap().get(p.as_str()).map(|(c, _)| c.clone())
            .ok_or_else(|| OsError::NotFound { path: p.as_str().into() })
    }
    fn write_atomic(&self, p: &HostPath, bytes: &[u8]) -> Result<(), OsError> {
        // The emit target: record the bytes with a fresh mtime (a real atomic tmp+rename would leave the same
        // observable state). Counted so the incrementality test can assert re-emit vs no-op.
        let mut tick = self.tick.lock().unwrap();
        *tick += 1;
        self.files.lock().unwrap().insert(p.as_str().into(), (bytes.to_vec(), *tick));
        Ok(())
    }
    fn exists(&self, p: &HostPath) -> Result<bool, OsError> { Ok(self.files.lock().unwrap().contains_key(p.as_str())) }
    fn stat(&self, p: &HostPath) -> Result<Metadata, OsError> {
        let g = self.files.lock().unwrap();
        let (c, mtime) = g.get(p.as_str()).ok_or_else(|| OsError::NotFound { path: p.as_str().into() })?;
        Ok(Metadata { kind: FileKind::File, len: c.len() as u64, mtime_nanos: *mtime, file_id: 0 })
    }
    fn lstat(&self, p: &HostPath) -> Result<Metadata, OsError> { self.stat(p) }
    fn list_dir(&self, p: &HostPath) -> Result<Vec<OsPathFragment>, OsError> {
        let prefix = format!("{}/", p.as_str());
        let g = self.files.lock().unwrap();
        let mut out: Vec<OsPathFragment> = g
            .keys()
            .filter_map(|k| k.strip_prefix(&prefix).filter(|r| !r.contains('/')))
            .map(OsPathFragment::new_unchecked)
            .collect();
        out.sort_by(|a, b| a.as_str().as_bytes().cmp(b.as_str().as_bytes()));
        Ok(out)
    }
    fn read_link(&self, p: &HostPath) -> Result<RawSymlinkTarget, OsError> {
        Err(OsError::NotFound { path: p.as_str().into() })
    }
    fn canonicalize(&self, p: &HostPath) -> Result<HostPath, OsError> { Ok(p.clone()) }
    fn raw_env(&self, _n: &EnvName) -> Option<OsValue> { None }
    fn spawn(&self, _s: &ProcessSpec) -> Result<ExitStatus, OsError> {
        Err(OsError::Unsupported { op: "spawn", detail: "test".into() })
    }
    fn path_policy(&self) -> &dyn OsPathPolicy { &self.policy }
}

// The `//hello:out.txt` fixture: a rule whose impl calls the write action with content "hello\n", declaring
// out.txt as its output. A REAL .bzl impl run through the Starlark seam + the `write_file` builtin.
const HELLO_RULES: &[u8] = b"NumberInfo = provider(\"NumberInfo\", fields = [\"x\"])\n\
def _impl(ctx):\n\
\x20   write_file(output = \"hello/out.txt\", content = \"hello\\n\")\n\
\x20   return [NumberInfo(x = 1)]\n\
my_rule = rule(implementation = _impl, attrs = {})\n";

fn hello_fs() -> Arc<RecordingFs> {
    let fs = Arc::new(RecordingFs::new());
    fs.set("/w/hello/rules.bzl", HELLO_RULES, 1);
    fs.set("/w/hello/BUILD.bazel", b"load(\":rules.bzl\", \"my_rule\")\nmy_rule(name = \"out.txt\")\n", 1);
    fs
}

/// Run `razel build //hello:out.txt` through the WHOLE cli → transport → daemon → host path, returning the
/// rendered client lines. Proves the wall-respecting seam works end to end (the cli never names the engine).
fn run_build_cli(session: Arc<razel_host::BuildSession>, pattern: &str) -> Vec<String> {
    let transport = razel_daemon::build_transport(session);
    razel_cli::run_call(&transport, &["build".to_string(), pattern.to_string()]).expect("the build call succeeds")
}

#[test]
fn build_emits_requested_output_to_disk() {
    // THE headline: `razel build //hello:out.txt` produces hello/out.txt == "hello\n" through the full
    // stack. Under `mutant_build_skips_output_emit` the emit is dropped, the file is absent, and this reds.
    let fs = hello_fs();
    let session = Arc::new(razel_host::BuildSession::new_write(fs.clone(), HostPath::new("/w")));

    let lines = run_build_cli(session, "//hello:out.txt");

    // The emitted file exists on disk with EXACTLY the declared content (real bytes, via write_atomic).
    assert_eq!(fs.get("/w/hello/out.txt"), Some(b"hello\n".to_vec()),
        "build must write the declared content to the target's output path");
    // ...and the client got a rendered event naming what was built (the protocol round-trip is real).
    assert_eq!(lines.len(), 1, "one output → one event line");
    assert!(lines[0].contains("hello/out.txt") && lines[0].contains("/w/hello/out.txt"),
        "the client rendered the built output + its host path, got {:?}", lines[0]);
}

#[test]
fn build_unsupported_pattern_fails_closed() {
    // v1 accepts only `//pkg:name`. A recursive pattern (`...`) and a bare name are typed fail-closed errors
    // surfaced through the transport (a CommsError), never a guess or an empty success.
    let fs = hello_fs();
    let session = Arc::new(razel_host::BuildSession::new_write(fs, HostPath::new("/w")));
    let transport = razel_daemon::build_transport(session);
    for bad in ["//hello:...", "hello", ":out.txt", "//hello"] {
        let r = razel_cli::run_call(&transport, &["build".to_string(), bad.to_string()]);
        assert!(r.is_err(), "unsupported pattern '{bad}' must fail the build closed through the transport");
    }
}
