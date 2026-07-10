//! `method_inventory_vs_ir` (RazelV4CommsProtocolLockdown §4) — THE headline anti-v3 gate.
//!
//! The daemon's served method set (the 9 exhaustively-dispatched request verbs + the `events.subscribe`
//! stream) must EQUAL the IR service inventory. A dispatched-but-unauthored or authored-but-undispatched
//! method is RED — the exact drift that rotted razelV3 (`build.stream`/`shutdown` living outside the IR).
//!
//! The IR inventory is `razel-wire-api/protocol/service_inventory.txt`, generated from the IR by
//! `protocol/regen.py` and embedded here at COMPILE time (the raw-OS wall bans std::fs in a member's tests,
//! so the gate cannot re-run tautc nor read the file at runtime).
//!
//! Mutant (tools/gate.sh runs it and requires RED):
//!   mutant_dispatch_method_not_in_ir → method_inventory_vs_ir

use std::collections::BTreeSet;

const IR_INVENTORY: &str = include_str!("../../razel-wire-api/protocol/service_inventory.txt");

#[test]
fn method_inventory_vs_ir() {
    let ir: BTreeSet<&str> = IR_INVENTORY.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
    let served: BTreeSet<&str> = razel_daemon::served_methods().into_iter().collect();

    assert_eq!(
        served, ir,
        "the daemon's served method set must EQUAL the IR service inventory (no dispatched-but-unauthored \
         nor authored-but-undispatched method).\n  served-but-not-in-IR: {:?}\n  in-IR-but-not-served: {:?}",
        served.difference(&ir).collect::<Vec<_>>(),
        ir.difference(&served).collect::<Vec<_>>(),
    );
}
