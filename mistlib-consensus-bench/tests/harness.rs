//! Checks that the harness itself reports what it should, on small clusters.

use mistlib_consensus_bench::client::Load;
use mistlib_consensus_bench::engine::{Kind, Setup};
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

/// The default build keeps the limit of the core; only the evaluation feature
/// lets the larger clusters run.
#[test]
fn raft_runs_more_than_64_learners_only_for_evaluation() {
    let cluster = |n| Config {
        voters: 16,
        ..config(Kind::Raft, n)
    };
    assert!(run(&cluster(80)).is_ok());
    let row = run(&cluster(300));
    if cfg!(feature = "raft-eval-learners") {
        let row = row.unwrap();
        assert_eq!(row.get("violations"), "0");
        assert_eq!(row.get("progressing_nodes"), "300/300");
    } else {
        assert!(row.unwrap_err().contains("64 learners"));
    }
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

/// Each follower has one append in flight, however fast commands arrive. The
/// messages per command must fall with the rate, not grow.
#[test]
fn raft_sends_less_per_command_when_commands_outpace_the_round_trip() {
    for n in [4, 16] {
        let messages = |rate| -> f64 {
            let row = run(&Config {
                load: Load::Open(rate),
                retry_ms: 30_000,
                ..config(Kind::Raft, n)
            })
            .unwrap();
            assert_eq!(row.get("violations"), "0");
            let committed: f64 = row.get("throughput_cps").parse().unwrap();
            assert!(committed > 0.98 * rate as f64, "{n} nodes: {committed}");
            row.get("msgs_per_cmd").parse().unwrap()
        };
        let per_command = [10, 15, 20, 50, 100, 1_000].map(messages);
        assert!(
            per_command.windows(2).all(|w| w[1] < w[0]),
            "{n} nodes: {per_command:?}"
        );
    }
}

#[test]
fn live_run_commits_in_one_order() {
    let row = live::run(&live::Config {
        setup: Setup {
            kind: Kind::Raft,
            n: 4,
            voters: 4,
            seed: 1,
            timeout_ms: None,
            store: None,
        },
        load: Load::Closed(4),
        batch: 4,
        payload: 32,
        warmup_ms: 800,
        duration_ms: 700,
    })
    .unwrap();
    assert_eq!(row.get("agree"), "true");
    assert_ne!(row.get("commands"), "0");
}

#[test]
fn raft_restarts_from_its_log_and_catches_up() {
    for fault in [Fault::Restart, Fault::RestartAll] {
        let row = run(&Config {
            fault,
            ..config(Kind::Raft, 4)
        })
        .unwrap();
        assert_eq!(row.get("violations"), "0", "{fault:?}");
        assert_eq!(row.get("progressing_nodes"), "4/4", "{fault:?}");
        assert_ne!(row.get("recovery_ms"), "", "{fault:?}");
    }
}

#[test]
fn raft_runs_repeat_exactly() {
    let columns = || {
        let row = run(&config(Kind::Raft, 7)).unwrap();
        ["p50_ms", "messages", "bytes"].map(|c| row.get(c).to_owned())
    };
    assert_eq!(columns(), columns());
}

/// The `bft` engine of the core crate.
#[cfg(feature = "bft")]
mod product {
    use super::*;

    fn run(config: &Config) -> mistlib_consensus_bench::stats::Row {
        super::run(config).unwrap()
    }

    #[test]
    fn same_seed_gives_the_same_simulated_result() {
        let (a, b) = (run(&config(Kind::Bft, 4)), run(&config(Kind::Bft, 4)));
        for column in ["commands", "p99_ms", "messages", "bytes", "verified"] {
            assert_eq!(a.get(column), b.get(column), "{column}");
        }
        assert_ne!(a.get("verified"), "0");
        assert_ne!(a.get("persists"), "0");
        assert_eq!(a.get("progressing_nodes"), "4/4");
    }

    #[test]
    fn tolerated_faults_keep_agreement_and_progress() {
        for fault in [
            Fault::Crash,
            Fault::Isolate,
            Fault::Partition,
            Fault::Restart,
            Fault::RestartAll,
            Fault::Equivocate,
            Fault::BadSignature,
            Fault::Slow,
        ] {
            let row = run(&Config {
                fault,
                duration_ms: 24_000,
                ..config(Kind::Bft, 7)
            });
            assert_eq!(row.get("violations"), "0", "{fault:?}");
            assert_eq!(row.get("halted"), "0", "{fault:?}");
            if fault == Fault::Equivocate {
                // The second copies did propose blocks of their own.
                assert_ne!(row.get("evil_proposals"), "0");
            }
            let (moving, correct) = row.get("progressing_nodes").split_once('/').unwrap();
            assert_eq!(moving, correct, "{fault:?}");
        }
    }

    #[test]
    fn more_than_f_byzantine_nodes_can_split_the_log() {
        let row = run(&Config {
            fault: Fault::Fork,
            faulty: 3,
            ..config(Kind::Bft, 7)
        });
        assert_ne!(row.get("violations"), "0");
    }

    #[test]
    fn a_vote_is_signed_once_and_a_command_hardly_sent_twice() {
        let n = 16;
        let row = run(&config(Kind::Bft, n as usize));
        let count = |column| row.get(column).parse::<u64>().unwrap();
        // Per block, one proposal and two votes per node are signed. Each is
        // stored, and so is the decision of every node.
        let blocks = count("persists") / (3 * n + 1);
        assert_ne!(blocks, 0);
        assert!(count("signed").abs_diff(blocks * (2 * n + 1)) <= 2 * n);
        let kinds = row.get("kinds").split(';');
        let sent = kinds.filter_map(|kind| kind.strip_prefix("command:"));
        let sent: Vec<u64> = sent
            .map(|kind| kind.split(':').next().unwrap().parse().unwrap())
            .collect();
        let needed = count("commands") * (n - 1);
        assert!(
            sent[0] <= needed * 5 / 4,
            "{} sent, {needed} needed",
            sent[0]
        );
    }

    #[test]
    fn learners_follow_without_voting() {
        let few = run(&config(Kind::Bft, 4));
        let many = run(&Config {
            voters: 4,
            ..config(Kind::Bft, 20)
        });
        assert_eq!(many.get("progressing_nodes"), "20/20");
        assert_eq!(few.get("signed"), many.get("signed"));
    }

    #[test]
    fn live_run_with_synced_files_commits_in_one_order() {
        let dir = std::env::temp_dir().join(format!("bench-harness-{}", std::process::id()));
        let row = live::run(&live::Config {
            setup: Setup {
                kind: Kind::Bft,
                n: 4,
                voters: 4,
                seed: 1,
                timeout_ms: None,
                store: Some(dir.clone()),
            },
            load: Load::Closed(1),
            batch: 4,
            payload: 32,
            warmup_ms: 300,
            duration_ms: 700,
        });
        std::fs::remove_dir_all(dir).unwrap();
        let row = row.unwrap();
        assert_eq!(row.get("agree"), "true");
        assert_ne!(row.get("commands"), "0");
    }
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
