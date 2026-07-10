//! `razel-daemon` (library) — the protocol composition root's server side. It holds ONE [`BuildSession`]
//! (the engine + blob store + workspace filesystem, wired by `razel-host`) and answers Request/Event calls
//! over the `razel-comms` transport seam. The shipped `razel` binary (`main.rs`) links `razel-cli`
//! AS A LIBRARY and hands it an in-memory transport backed by this handler — the ratified `--batch`
//! multi-call shape (Wall Lockdown §5 item 4).
//!
//! Wall: role `root`. The daemon interprets the wire IR (`razel-wire-api`) and delegates ALL build wiring to
//! `razel-host` — it never names an engine / exec-api / os-api / action type. The `razel-cli` CRATE stays
//! inside CLIENT_CLOSURE; the wall holds at the razel-host library seam.

use razel_cli::{REQ_TARGET_PATTERN, REQ_VERB};
use razel_comms::{CommsError, Event, InMemoryTransport, Request};
use razel_host::BuildSession;
use razel_wire_api::WireValue;
use std::sync::Arc;

/// Decode a protocol `Request` into the (verb, pattern) of a `build` call — or a typed usage error. The
/// daemon interprets the client's PLAIN wire DATA here (int-keyed tags from `razel-cli`), never the reverse.
/// Fail-closed: a non-`build` verb, a malformed map, or a non-text pattern is a `CommsError::Transport`
/// carrying diagnostic text (never a silent default request).
fn decode_build_pattern(req: &Request) -> Result<String, CommsError> {
    let bad = |detail: String| CommsError::Transport { detail };
    let verb = req.0.field(REQ_VERB).and_then(|v| v.as_text()).map_err(|e| bad(format!("request verb: {e:?}")))?;
    if verb != "build" {
        return Err(bad(format!("unsupported verb '{verb}' (this daemon slice serves only 'build')")));
    }
    let pattern = req
        .0
        .field(REQ_TARGET_PATTERN)
        .and_then(|v| v.as_text())
        .map_err(|e| bad(format!("build target pattern: {e:?}")))?;
    Ok(pattern.to_string())
}

/// Serve ONE `build` request against a session: decode → run the build (which emits the outputs to disk) →
/// render one `Event` per emitted output (its exec-relative path). A build/usage error becomes a typed
/// `CommsError::Transport` (the protocol's fail-closed surface) — never an empty "success".
pub fn serve_build(session: &BuildSession, req: &Request) -> Result<Vec<Event>, CommsError> {
    let pattern = decode_build_pattern(req)?;
    let built = session
        .build(&pattern)
        .map_err(|e| CommsError::Transport { detail: format!("build //{pattern} failed: {e:?}", pattern = pattern) })?;
    // The events report WHAT was built to WHERE — plain wire text the client renders. (The richer taut
    // Event schema — Progress/Hello — lands later, DR55 C14; the shape here is the load-bearing seam.)
    Ok(built
        .into_iter()
        .map(|o| Event(WireValue::Text(format!("built {} -> {}", o.exec_path, o.host_path_str()))))
        .collect())
}

/// An in-memory `Transport` whose handler serves `build` requests against `session` — the embedded server
/// the composition root hands to the cli-as-library. The engine enters the process graph HERE (via the
/// captured session), never in `razel-cli`.
pub fn build_transport(session: Arc<BuildSession>) -> InMemoryTransport {
    InMemoryTransport::new(move |req: Request| serve_build(&session, &req))
}
