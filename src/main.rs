//! `razel-daemon` — the SECOND composition root (role `root`, joining `razel-host`): hosts the engine
//! behind the Request/Event protocol. This is the ratified `--batch` shape (lockdown §5 item 4): the
//! shipped `razel` binary is THIS daemon-rooted multi-call binary — it links `razel-cli` AS A LIBRARY
//! and hands it an in-memory `razel_comms::Transport`, so ADR-0006's embedded-server requirement and
//! gate G7 reconcile at this composition root. The `razel-cli` CRATE still cannot name an engine type;
//! the wall holds at the library seam and there is never a second build implementation.
//!
//! SKELETON: the handler echoes (the protocol schema lands later, DR55 C14); the razel-host assembly
//! surface is referenced so the root wiring is IN the dep graph from inception. No std::process /
//! std::env here either — exit codes and argv route through the OS seam when the real daemon lands.

use razel_comms::{CommsError, Event, InMemoryTransport, Request};

fn main() {
    // The engine enters the dependency graph HERE and only here (root wiring). SKELETON: hold the
    // assembly entry point; the real handler will answer requests over an engine built by it.
    let _host_assembly = razel_host::build_loading_engine;

    // The embedded server: an in-memory transport implementing the razel-comms seam. Its handler is
    // server-side business the client never sees.
    let transport = InMemoryTransport::new(|req: Request| -> Result<Vec<Event>, CommsError> {
        Ok(vec![Event(req.0)]) // stub: echo
    });

    // ...handed to the cli-as-library, called MORE THAN ONCE over the one live transport: the
    // multi-call proof. A second build path does not exist to take.
    for args in [
        vec!["ping".to_string(), "multi-call one".to_string()],
        vec!["ping".to_string(), "multi-call two".to_string()],
    ] {
        match razel_cli::run_call(&transport, &args) {
            Ok(lines) => {
                for line in lines {
                    println!("razel-daemon> {line}");
                }
            }
            Err(e) => {
                println!("razel-daemon> call failed (typed, fail-closed): {e:?}");
                return;
            }
        }
    }
}
