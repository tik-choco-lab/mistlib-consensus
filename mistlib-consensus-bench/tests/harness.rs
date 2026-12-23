//! Checks that the harness itself reports what it should, on small clusters.

use mistlib_consensus_bench::client::Load;
use mistlib_consensus_bench::engine::Kind;
use mistlib_consensus_bench::live;
use mistlib_consensus_bench::sim::{run, Config, Fault};

fn config(kind: Kind, n: usize) -> Config {
    Config {
        load: Load::Open(10),
        retry_ms: 1_000,
        warmup_ms: 1_000,
        duration_ms: 9_000,
        fault_ms: 3_000,
        heal_ms: 5_000,
        ..Config::new(kind, n)
    }
}

#[test]
fn raft_commits_and_reports_no_signatures() {
    let row = run(&config(Kind::Raft, 4)).unwrap();
    assert_eq!(row.get("violations"), "0");
    assert_eq!(row.get("progressing_nodes"), "4/4");
    assert_eq!(row.get("verified"), "0");
}

#[test]
fn raft_rejects_more_voters_than_the_core_supports() {
    assert!(run(&config(Kind::Raft, 65)).is_err());
}

/// Raft trusts its members, so one forger is enough to split the log. This
/// also shows that the harness notices disagreement.
#[test]
fn raft_forger_is_reported_as_a_violation() {
    let row = run(&Config {
        fault: Fault::Forge,
        ..config(Kind::Raft, 4)
    })
    .unwrap();
    assert_ne!(row.get("violations"), "0");
}

/// While commands arrive faster than one round trip, every acknowledgement
/// triggers another append and the append exchanges pile up.
#[test]
fn raft_append_exchanges_pile_up_when_commands_outpace_the_round_trip() {
    let messages = |rate| -> f64 {
        let row = run(&Config {
            load: Load::Open(rate),
            ..config(Kind::Raft, 4)
        })
        .unwrap();
        row.get("msgs_per_cmd").parse().unwrap()
    };
    assert!(messages(20) > 10.0 * messages(10));
}

#[test]
fn live_run_commits_in_one_order() {
    let row = live::run(&live::Config {
        kind: Kind::Raft,
        n: 4,
        load: Load::Closed(4),
        batch: 4,
        payload: 32,
        warmup_ms: 800,
        duration_ms: 700,
        timeout_ms: None,
    })
    .unwrap();
    assert_eq!(row.get("agree"), "true");
    assert_ne!(row.get("commands"), "0");
}

#[cfg(feature = "hotstuff")]
mod bft {
    use super::*;

    const ENGINES: [Kind; 2] = [Kind::HotStuff, Kind::Proto];

    #[test]
    fn same_seed_gives_the_same_simulated_result() {
        for kind in ENGINES {
            let (a, b) = (config(kind, 4), config(kind, 4));
            let (a, b) = (run(&a).unwrap(), run(&b).unwrap());
            for column in [
                "commands", "p50_ms", "p99_ms", "messages", "bytes", "verified",
            ] {
                assert_eq!(a.get(column), b.get(column), "{kind:?} {column}");
            }
            assert_eq!(a.get("progressing_nodes"), "4/4");
        }
    }

    #[test]
    fn tolerated_byzantine_faults_keep_agreement_and_progress() {
        for kind in ENGINES {
            for fault in [Fault::Equivocate, Fault::BadSignature, Fault::Slow] {
                let row = run(&Config {
                    fault,
                    duration_ms: 14_000,
                    ..config(kind, 7)
                })
                .unwrap();
                assert_eq!(row.get("violations"), "0", "{kind:?} {fault:?}");
                assert_eq!(row.get("progressing_nodes"), "5/5", "{kind:?} {fault:?}");
            }
        }
    }

    #[test]
    fn more_than_f_byzantine_nodes_can_split_both_engines() {
        for kind in ENGINES {
            let row = run(&Config {
                fault: Fault::Fork,
                faulty: 3,
                ..config(kind, 7)
            })
            .unwrap();
            assert_ne!(row.get("violations"), "0", "{kind:?}");
        }
    }

    /// Known limitation, see `docs/benchmarks.ja.md`: votes for the block
    /// before a dead leader's view are lost, so with n = 4 no three
    /// consecutive views are ever certified. Update the docs when this fails.
    #[test]
    fn hotstuff_with_four_validators_stops_committing_after_one_crash() {
        let crash = |kind, n| {
            let row = run(&Config {
                fault: Fault::Crash,
                faulty: 1,
                duration_ms: 24_000,
                ..config(kind, n)
            })
            .unwrap();
            assert_eq!(row.get("violations"), "0");
            row.get("progressing_nodes").to_owned()
        };
        assert_eq!(crash(Kind::HotStuff, 4), "0/3");
        assert_eq!(crash(Kind::HotStuff, 7), "6/6");
        assert_eq!(crash(Kind::Proto, 4), "3/3");
    }
}
