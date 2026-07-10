//! `razel-daemon` — the shipped multi-call binary (the ratified daemon-rooted shape, lockdown ruling ii).
//! It is the ONE place impls are injected: it constructs `DarwinSystem`, reads its command line via
//! `System::args()` (the sanctioned argv capability — the raw-OS wall bans `std::env` here), builds a
//! `BuildSession` (engine wiring delegated to `razel-host`), and drives the protocol over a `razel-comms`
//! transport — a real UDS socket (`serve`) or the in-memory embedded server (`batch`, the `--batch` shape).
//! `razel-cli` is linked AS A LIBRARY and handed the transport; it never constructs a transport or a System,
//! so the CLIENT_CLOSURE holds and there is never a second build.

use std::sync::Arc;

use razel_comms::{serve_connection, CommsError, Server};
use razel_host::BuildSession;
use razel_os_api::{HostPath, System};
use razel_os_darwin::DarwinSystem;

fn main() {
    // Impl injection at the root: the engine + the OS enter the process graph HERE and only here.
    let sys: Arc<dyn System> = Arc::new(DarwinSystem);
    let args = sys.args(); // argv via the System seam — never std::env (the wall-forced gap, now sanctioned)

    match args.get(1).map(String::as_str) {
        Some("serve") => {
            let sock = args.get(2).cloned().unwrap_or_else(|| "/tmp/razel.sock".to_string());
            serve(sys, &sock);
        }
        Some("batch") => {
            let rest: Vec<String> = args.iter().skip(2).cloned().collect(); // e.g. ["build", "//hello:out.txt"]
            batch(sys, &rest);
        }
        _ => {
            println!("razel-daemon: usage:");
            println!("  razel-daemon serve <sock>            # serve the protocol over a UDS socket (primary)");
            println!("  razel-daemon batch build <pattern>   # run one build in-process (the ratified --batch shape)");
        }
    }
}

/// A build session rooted at the current working directory (read through the System seam).
fn workspace_session(sys: Arc<dyn System>) -> Arc<BuildSession> {
    let root = sys.cwd().unwrap_or_else(|_| HostPath::new("."));
    Arc::new(BuildSession::new_write(sys, root))
}

/// The `--batch` path: an in-memory transport over the SAME server dispatch, driven by cli-as-library.
fn batch(sys: Arc<dyn System>, args: &[String]) {
    let transport = razel_daemon::build_transport(workspace_session(sys));
    match razel_cli::run_call(&transport, args) {
        Ok(lines) => {
            for line in lines {
                println!("{line}");
            }
        }
        Err(e) => eprintln!("razel-daemon: call failed (typed, fail-closed): {e:?}"),
    }
}

/// The primary path: serve the protocol over a real UDS socket (sequential connections in v1; a real
/// server spawns a worker per connection — additive).
fn serve(sys: Arc<dyn System>, sock: &str) {
    let server: Arc<dyn Server> = Arc::new(razel_daemon::BuildServer::new(workspace_session(sys.clone())));
    let listener = match sys.uds_bind_listen(&HostPath::new(sock.to_string())) {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("razel-daemon: bind {sock} failed: {e:?}");
            return;
        }
    };
    println!("razel-daemon: serving on {sock}");
    loop {
        match sys.uds_accept(&listener) {
            Ok(stream) => {
                if let Err(e) = serve_connection(sys.clone(), stream, server.clone()) {
                    if !matches!(e, CommsError::Closed) {
                        eprintln!("razel-daemon: connection error: {e:?}");
                    }
                }
            }
            Err(e) => {
                eprintln!("razel-daemon: accept failed: {e:?}");
                return;
            }
        }
    }
}
