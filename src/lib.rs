//! `razel-daemon` (library) — the protocol composition root's server side. It holds ONE [`BuildSession`]
//! (the engine + blob store + workspace filesystem, wired by `razel-host`) and answers the typed protocol
//! over the `razel-comms` seam by implementing [`razel_comms::Server`]: an EXHAUSTIVE match over the typed
//! `Request` (a new IR verb that isn't wired breaks compilation — the anti-drift chain) + a per-invocation
//! event log. Both transports (UDS + in-memory `--batch`) drive this ONE dispatch, so there is never a
//! second build (the razelV3 trap).
//!
//! Wall: role `root`. The daemon interprets the wire IR (`razel-wire-api`) and delegates ALL build wiring
//! to `razel-host` — it never names an engine / exec-api / action type. Events flow through the taut-shape
//! log shell: `Accepted` is record #1, the terminal `Result`/`Error` is followed by `Seal`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use razel_comms::{CommsError, Event, LogReadRequest, LogReadResponse, LogRegistry, Request, Reply, Server};
use razel_host::BuildSession;
use razel_wire_api::protocol::generated as gen;

pub mod client;

/// The daemon's build server: one session behind the protocol + a per-invocation event log registry + a
/// shutdown latch (a `shutdown` request sets it; the serve loop breaks after the connection, so the daemon
/// process exits — the mechanism a client uses to stop a warm daemon; reuses the IR `ShutdownRequest`, no
/// new wire types).
pub struct BuildServer {
    session: Arc<BuildSession>,
    logs: LogRegistry,
    server_version: String,
    shutdown: AtomicBool,
}

impl BuildServer {
    pub fn new(session: Arc<BuildSession>) -> Self {
        BuildServer { session, logs: LogRegistry::new(), server_version: env_version(), shutdown: AtomicBool::new(false) }
    }

    /// Has a `shutdown` request latched? The serve loop checks this after each connection and breaks to
    /// exit the daemon process (graceful — the in-flight connection was already served).
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// The hello negotiation: protocol intersection. v1 speaks protocol 1; no overlap → typed VersionMismatch.
    fn hello(&self, h: gen::Hello) -> Event {
        if h.protocol_min > 1 || h.protocol_max < 1 {
            return Event::Error(gen::ProtocolError {
                code: gen::ProtocolErrorCode::VersionMismatch,
                detail: Some(format!("client protocol [{},{}] does not overlap server 1", h.protocol_min, h.protocol_max)),
            });
        }
        Event::Welcome(gen::Welcome {
            protocol: 1,
            server_version: self.server_version.clone(),
            features: vec![gen::FeatureId::Base],
        })
    }

    /// Submit a build: mint an invocation + log, push `Accepted` (record #1), run the T10 build into the
    /// log (terminal `Result` or `Error`), then `Seal`. The events are drained by the caller via the cursor
    /// loop. v1 runs synchronously (WriteStrategy completes fast); an async spawn is an additive change.
    fn submit_build(&self, req: gen::BuildRequest) -> Reply {
        let (invocation_id, log) = self.logs.create();
        // Accepted — record #1 (REQ-COMMS: Accepted is the first event).
        log.push_payload(Event::stream_payload(&event_kind(gen::EventKind::Accepted, |e| {
            e.node = Some(gen::NodeEvent { activity: gen::ActivityKind::Build, completed: None, total: None });
        })));
        // The build: args[0] is the target pattern (the CLI packs exactly one).
        let pattern = req.args.first().cloned().unwrap_or_default();
        match self.session.build(&pattern) {
            Ok(outputs) => {
                let built: Vec<gen::BuiltOutput> = outputs
                    .into_iter()
                    .map(|o| gen::BuiltOutput { exec_path: o.exec_path.clone(), host_path: o.host_path_str().to_string() })
                    .collect();
                log.push_payload(Event::stream_payload(&event_kind(gen::EventKind::Result, |e| {
                    e.result = Some(gen::ResultPayload { success: true, outputs: built });
                })));
            }
            Err(e) => {
                log.push_payload(Event::stream_payload(&event_kind(gen::EventKind::Error, |ev| {
                    ev.error = Some(gen::ProtocolError {
                        code: gen::ProtocolErrorCode::BuildFailed,
                        detail: Some(format!("build {pattern} failed: {e:?}")),
                    });
                })));
            }
        }
        log.seal();
        Reply::Stream { invocation_id }
    }
}

impl Server for BuildServer {
    /// The EXHAUSTIVE dispatch — one arm per typed `Request`. A verb wired here MUST exist in the IR; the
    /// `method_inventory_vs_ir` gate proves the served set equals the IR service inventory.
    fn dispatch(&self, req: Request) -> Result<Reply, CommsError> {
        Ok(match req {
            Request::Hello(h) => Reply::Ack(self.hello(h)),
            Request::Build(b) => self.submit_build(b),
            // v1 wires only `build`; run/query ack a typed Unsupported (never a silent success).
            Request::Run(_) => Reply::Ack(unsupported("run")),
            Request::Query(_) => Reply::Ack(unsupported("query")),
            // affected → typed Unsupported ProtocolError v1 (flagged in the lockdown §3).
            Request::Affected(_) => Reply::Ack(unsupported("affected")),
            Request::Version => Reply::Ack(Event::VersionInfo(gen::VersionInfo {
                server_version: self.server_version.clone(),
                protocol: 1,
            })),
            Request::Ping => Reply::Ack(Event::Pong(gen::Pong { token: None })),
            // v1 builds run synchronously, so there is nothing in-flight to cancel.
            Request::Cancel(c) => Reply::Ack(Event::CancelAck(gen::CancelAck { invocation_id: c.invocation_id, accepted: false })),
            Request::Shutdown(s) => {
                // Latch shutdown: the serve loop breaks after this connection, so the daemon process exits
                // (the mechanism a client uses to stop a warm daemon). The IR `drain` semantics are a residual.
                self.shutdown.store(true, Ordering::SeqCst);
                Reply::Ack(Event::ShutdownAck(gen::ShutdownAck { draining: s.drain }))
            }
        })
    }

    fn read_log(&self, invocation_id: &str, req: LogReadRequest) -> Result<LogReadResponse, CommsError> {
        let log = self
            .logs
            .get(invocation_id)
            .ok_or_else(|| CommsError::Protocol { detail: format!("unknown invocation '{invocation_id}'") })?;
        Ok(log.read(&req))
    }
}

fn unsupported(op: &str) -> Event {
    Event::Error(gen::ProtocolError {
        code: gen::ProtocolErrorCode::Unsupported,
        detail: Some(format!("verb '{op}' is not supported in this v1 daemon slice")),
    })
}

/// Build a generated `Event` of `kind`, filling the arm-specific optional with `fill`.
fn event_kind(kind: gen::EventKind, fill: impl FnOnce(&mut gen::Event)) -> gen::Event {
    let mut e = gen::Event { kind, ..Default::default() };
    fill(&mut e);
    e
}

fn env_version() -> String {
    "razel-daemon/0.1.0".to_string()
}

/// The methods this daemon SERVES: the 9 request verbs (dispatched exhaustively above) + the
/// `events.subscribe` stream (served by `read_log`). The `method_inventory_vs_ir` gate asserts this set
/// EQUALS the IR service inventory (`razel-wire-api/protocol/service_inventory.txt`) — a dispatched-but-
/// unauthored or authored-but-undispatched method is RED (the headline anti-v3 gate).
pub fn served_methods() -> Vec<&'static str> {
    let mut methods: Vec<&'static str> = razel_comms::wire::REQUEST_METHODS.to_vec();
    methods.push("events.subscribe"); // the one shape="log" out method, served by read_log
    // MUTANT `mutant_dispatch_method_not_in_ir`: a hand-dispatched verb absent from the IR — the exact
    // razelV3 drift REQ-COMMS-012 forbids. `method_inventory_vs_ir` must go RED. Never enable in a real build.
    #[cfg(feature = "mutant_dispatch_method_not_in_ir")]
    methods.push("secret_backdoor");
    methods
}

/// An in-memory `Transport` whose server serves `build` against `session` — the embedded server the
/// composition root hands to the cli-as-library (the ratified `--batch` shape). The engine enters the
/// process graph HERE (via the captured session), never in `razel-cli`.
pub fn build_transport(session: Arc<BuildSession>) -> razel_comms::InMemoryTransport {
    razel_comms::InMemoryTransport::new(Arc::new(BuildServer::new(session)))
}
