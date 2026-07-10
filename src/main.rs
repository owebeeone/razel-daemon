//! `razel-daemon` — the SECOND composition root (role `root`, joining `razel-host`): hosts the engine
//! behind the Request/Event protocol. This is the ratified `--batch` shape (lockdown §5 item 4): the
//! shipped `razel` binary is THIS daemon-rooted multi-call binary — it links `razel-cli` AS A LIBRARY
//! and hands it an in-memory `razel_comms::Transport`, so ADR-0006's embedded-server requirement and
//! gate G7 reconcile at this composition root. The `razel-cli` CRATE still cannot name an engine type;
//! the wall holds at the library seam and there is never a second build implementation.
//!
//! The `build` verb's server side is [`razel_daemon::serve_build`] / [`razel_daemon::build_transport`]
//! (the library). What the shipped bin still lacks in v1: an argv source and a `System` source — the
//! raw-OS wall bans `std::env` here, and the daemon's allow set names no `System` impl (a real
//! `System` must arrive through a razel-host constructor that does not exist yet). So the durable
//! end-to-end proof of `build` is the integration test (`razel-daemon/tests/build_slice.rs`) driving
//! cli → transport → daemon → host; this bin holds the assembly entry points in the dep graph and
//! demonstrates the multi-call transport shape with the pre-`build` echo skeleton.

use razel_comms::{CommsError, Event, InMemoryTransport, Request};

fn main() {
    // The engine + the build handler enter the dependency graph HERE and only here (root wiring).
    let _host_assembly = razel_host::build_loading_engine;
    let _build_handler = razel_daemon::build_transport; // the `build` verb's server side (needs a session)

    // The embedded server: an in-memory transport implementing the razel-comms seam. SKELETON handler
    // (echo) until the bin gains an argv + System source; the real `build` path is exercised by the
    // integration test through `razel_daemon::build_transport`.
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
