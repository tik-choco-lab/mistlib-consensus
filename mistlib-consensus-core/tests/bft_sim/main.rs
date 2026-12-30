//! Deterministic simulation and fault injection for the BFT engine.
//!
//! Each scenario runs real engines over a virtual network. Agreement and
//! single voting are checked in every step by [`world::World`]; the scenarios
//! add what should happen, and by when.

mod adversary;
mod properties;
mod world;

use adversary::Behavior;
use mistlib_consensus_core::bft::*;
use rand::Rng;
use world::{key, node_id, Network, World};

/// Generous bound for progress once the network is timely again, covering
/// the long timeouts that build up during the bad phase.
const RECOVERY: u64 = 600_000;

/// Runs independent seeds on a few threads.
fn for_seeds(seeds: std::ops::Range<u64>, run: impl Fn(u64) + Sync) {
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if seed >= seeds.end {
                    break;
                }
                run(seed);
            });
        }
    });
}

#[test]
fn a_healthy_cluster_decides_without_waiting_for_timeouts() {
    let mut world = World::new(4, 0, 0, Behavior::Silent, 1);
    for i in 0..4 {
        let id = world.submit(i, &[i as u8]);
        let took = world.run_until(5000, "decision", |w| w.everyone_decided(&[id]));
        assert!(took < 1000, "took {took} ms, so a timeout was involved");
    }
}

#[test]
fn an_idle_cluster_signs_nothing() {
    let mut world = World::new(4, 0, 0, Behavior::Silent, 2);
    let id = world.submit(0, b"only");
    world.run_until(5000, "decision", |w| w.everyone_decided(&[id]));
    world.run_for(60_000);
    assert_eq!(world.chain.len(), 1);
    for node in &world.nodes {
        assert!(!node.engine.as_ref().unwrap().record().has_signed());
    }
}

#[test]
fn a_command_is_sent_again_only_after_it_had_time_to_arrive() {
    let genesis = Genesis::new("resend", (0..4).map(|i| key(i).id()).collect()).unwrap();
    let engine = |i: usize| {
        let store = VolatileStore::new();
        let recovered = futures::executor::block_on(storage::recover(&store, &genesis)).unwrap();
        let validator = std::sync::Arc::new(AcceptAll);
        Engine::new(key(i), BftConfig::default(), validator, recovered)
    };
    // The status of a peer that has no commands.
    let status = engine(1)
        .step(Input::PeerConnected(node_id(0)))
        .into_iter()
        .find_map(|effect| match effect {
            Effect::Send { message, .. } => Some(message),
            _ => None,
        })
        .unwrap();
    // Which commands the node sends to `peer` when that status arrives.
    let resent = |node: &mut Engine, peer: usize| -> Vec<Command> {
        let input = Input::Received {
            from: node_id(peer),
            message: status.clone(),
        };
        let sent = node.step(input).into_iter().filter_map(|e| match e {
            Effect::Send {
                to,
                message: Message::Command(command),
            } if to == node_id(peer) => Some(command),
            _ => None,
        });
        sent.collect()
    };
    let own = Command {
        nonce: [1; 16],
        data: b"own".to_vec(),
    };
    let relayed = Command {
        nonce: [2; 16],
        data: b"relayed".to_vec(),
    };

    let mut node = engine(0);
    for peer in [1, 2] {
        node.step(Input::PeerConnected(node_id(peer)));
    }
    let (_, effects) = node.submit(own.clone()).unwrap();
    assert!(effects.contains(&Effect::Broadcast(Message::Command(own.clone()))));
    node.step(Input::Received {
        from: node_id(2),
        message: Message::Command(relayed.clone()),
    });
    assert!(resent(&mut node, 1).is_empty());
    // This peer was not there when the commands went out.
    node.step(Input::PeerConnected(node_id(3)));
    assert_eq!(resent(&mut node, 3), [own.clone(), relayed.clone()]);

    node.step(Input::Timer(TimerId::Status));
    assert!(resent(&mut node, 1).is_empty());
    node.step(Input::Timer(TimerId::Status));
    // By now both are lost, also the one whose sender may be gone.
    assert_eq!(resent(&mut node, 1), [own, relayed]);
}

#[test]
fn a_silent_leader_costs_one_round() {
    // The adversary holds one key, so it leads some heights.
    let mut world = World::new(4, 1, 0, Behavior::Silent, 3);
    for i in 0..8 {
        let id = world.submit(i % 3, &[i as u8]);
        let took = world.run_until(20_000, "decision", |w| w.everyone_decided(&[id]));
        assert!(took < 4000, "took {took} ms");
    }
}

#[test]
fn five_consecutive_stopped_proposers_delay_the_next_commit() {
    let mut world = World::new(16, 0, 0, Behavior::Silent, 16);
    // Isolate timer waits from message latency.
    world.network = Network {
        min_delay: 0,
        max_delay: 0,
        ..Network::GOOD
    };

    let first = world.submit(0, b"before");
    world.run_until(5000, "first commit", |w| w.everyone_decided(&[first]));
    let before = world.now;

    // Rotation follows validator IDs, not simulation node indices.
    let proposer = |round| {
        let id = world.genesis.validators().proposer(2, round);
        world.nodes.iter().position(|n| n.key.id() == id).unwrap()
    };
    let submitter = proposer(5);
    let stopped: Vec<_> = (0..5).map(proposer).collect();
    for i in stopped {
        world.crash(i);
    }
    let live: Vec<_> = (0..16)
        .filter(|&i| world.nodes[i].engine.is_some())
        .collect();
    assert_eq!(live.len(), 11);

    let second = world.submit(submitter, b"after");
    world.run_until(60_000, "second commit", |w| {
        live.iter().all(|&i| w.has_decided(i, &[second]))
    });
    let gap_ms = world.now - before;
    let expected = [world.chain[&1], world.chain[&2]];
    for i in live {
        assert_eq!(world.nodes[i].decided, expected, "node {i}");
    }
    // A nil prevote quorum immediately triggers nil precommits. Only the
    // proposal and precommit timers expire in each of rounds 0 through 4.
    // The next proposer commits in round 5 without waiting for a timer.
    assert_eq!(gap_ms, 3_000 + 4_500 + 6_000 + 7_500 + 9_000);
}

#[test]
fn faulty_validators_neither_split_nor_stop_the_cluster() {
    for_seeds(0..6, |seed| {
        for (n, f) in [(4, 1), (5, 1), (6, 1), (7, 2)] {
            for behavior in Behavior::ALL {
                let mut world = World::new(n, f, 0, behavior, seed);
                for round in 0..4u8 {
                    let id = world.submit(round as usize % (n - f), &[round]);
                    world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&[id]));
                }
            }
        }
    });
}

#[test]
fn double_votes_are_reported_with_proof() {
    let reported = std::sync::atomic::AtomicBool::new(false);
    // Whether both votes reach one node before a decision is up to chance, in
    // about half of these runs.
    for_seeds(0..20, |seed| {
        let mut world = World::new(4, 1, 0, Behavior::DoubleVote, seed);
        for i in 0..5 {
            let id = world.submit(0, &[i]);
            world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&[id]));
        }
        // `World` verifies every report and that only faulty keys are accused.
        if world.nodes.iter().any(|n| !n.evidence.is_empty()) {
            reported.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    });
    assert!(reported.into_inner());
}

#[test]
fn a_minority_partition_waits_and_catches_up() {
    let mut world = World::new(4, 0, 0, Behavior::Silent, 5);
    world.partition(&[&[0, 1, 2], &[3]]);
    let ids: Vec<_> = (0..20)
        .map(|i| {
            let id = world.submit(i % 3, &[i as u8]);
            world.run_for(3000);
            id
        })
        .collect();
    assert!((0..3).all(|i| world.has_decided(i, &ids)));
    assert!(world.nodes[3].decided.is_empty());
    let isolated = world.nodes[3].engine.as_ref().unwrap().progress();
    assert_eq!((isolated.height, isolated.round), (1, 0));
    world.heal();
    let took = world.run_until(20_000, "catch-up", |w| w.everyone_decided(&ids));
    assert!(took < 5000, "took {took} ms");
}

#[test]
fn an_even_partition_stops_and_resumes() {
    let mut world = World::new(4, 0, 0, Behavior::Silent, 6);
    world.partition(&[&[0, 1], &[2, 3]]);
    let ids = [world.submit(0, b"left"), world.submit(2, b"right")];
    world.run_for(120_000);
    assert!(world.chain.is_empty());
    world.heal();
    world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&ids));
}

#[test]
fn votes_reach_validators_without_a_direct_link() {
    // A ring: everyone lacks the link to the opposite node, and the silent
    // faulty validator does not relay.
    let mut world = World::new(5, 0, 0, Behavior::Silent, 7);
    for i in 0..5 {
        world.cut_link(i, (i + 2) % 5);
    }
    for i in 0..5 {
        let id = world.submit(i, &[i as u8]);
        world.run_until(60_000, "decision", |w| w.everyone_decided(&[id]));
    }
}

#[test]
fn flapping_links_only_delay() {
    let mut world = World::new(4, 0, 0, Behavior::Silent, 8);
    let mut ids = Vec::new();
    for i in 0..30u8 {
        ids.push(world.submit(usize::from(i) % 4, &[i]));
        let (a, b) = (world.rng.gen_range(0..4), world.rng.gen_range(0..4));
        world.cut.clear();
        world.cut_link(a, b);
        for (x, y) in [(a, b), (b, a)] {
            if let Some(engine) = &mut world.nodes[x].engine {
                engine.step(Input::PeerDisconnected(node_id(y)));
                engine.step(Input::PeerConnected(node_id(y)));
            }
        }
        world.run_for(700);
    }
    world.heal();
    world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&ids));
}

#[test]
fn a_restart_of_everyone_keeps_what_was_locked() {
    for_seeds(0..40, |seed| {
        let mut world = World::new(4, 0, 0, Behavior::Silent, seed);
        let mut ids = Vec::new();
        for i in 0..4 {
            ids.push(world.submit(i, &[i as u8]));
            // Stop everyone at an arbitrary moment of the vote.
            let pause = world.rng.gen_range(1..400);
            world.run_for(pause);
            for i in 0..4 {
                world.crash(i);
            }
            for i in 0..4 {
                world.restart_after(i, 10);
            }
            world.run_for(20);
        }
        // The queue is volatile; applications submit again.
        let again = world.submit(0, b"again");
        world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&[again]));
    });
}

/// One node alone reaches round 1 and then everyone restarts. The others can
/// only follow if it kept the votes that got it there: with one validator
/// silent, their own two votes are not enough to leave round 0.
#[test]
fn a_restart_of_everyone_does_not_strand_nodes_in_different_rounds() {
    for_seeds(0..10, |seed| {
        let mut world = World::new(4, 1, 0, Behavior::Silent, seed);
        let engine = |w: &World, i: usize| w.nodes[i].engine.as_ref().unwrap().progress();
        // Go to a height that the silent validator leads.
        while engine(&world, 0).proposer != key(3).id() {
            let id = world.submit(0, b"advance");
            world.run_until(20_000, "decision", |w| w.everyone_decided(&[id]));
        }
        world.submit(0, b"stuck");
        // The last node to see the prevotes gets everyone's precommit, but
        // its own precommit stays unheard.
        let voted = |w: &World| {
            let waiting: Vec<_> = (0..3)
                .filter(|i| engine(w, *i).step != Step::Precommit)
                .collect();
            waiting
        };
        world.run_until(10_000, "precommits", |w| voted(w).len() == 1);
        let ahead = voted(&world)[0];
        world.cut.extend((0..3).map(|to| (ahead, to)));
        world.run_until(20_000, "a vote in round 1", |w| {
            let record = w.nodes[ahead].engine.as_ref().unwrap().record();
            record.round == 1 && record.has_signed()
        });
        assert!((0..3).all(|i| i == ahead || engine(&world, i).round == 0));
        for i in 0..3 {
            world.crash(i);
        }
        world.heal();
        let id = world.submit(0, b"again");
        world.run_until(60_000, "decision", |w| w.everyone_decided(&[id]));
    });
}

#[test]
fn crashes_around_every_write_never_cause_a_second_vote() {
    for_seeds(0..40, |seed| {
        let f = usize::from(seed % 2 == 0);
        let mut world = World::new(4, f, 0, Behavior::Everything, seed);
        world.crash_rate = 0.02;
        for i in 0..6 {
            world.submit(i % 3, &[i as u8]);
            world.run_for(5000);
        }
        world.heal();
        let id = world.submit(0, b"end");
        world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&[id]));
    });
}

#[test]
fn chaos_is_safe_and_ends_when_the_network_recovers() {
    for_seeds(0..60, |seed| {
        let (n, f) = [(4, 1), (5, 1), (7, 2)][seed as usize % 3];
        let behavior = Behavior::ALL[seed as usize / 3 % 4];
        let mut world = World::new(n, f, 1, behavior, seed);
        world.network = Network::BAD;
        world.crash_rate = 0.002;
        for i in 0..8 {
            world.submit(i % (n - f), &[i as u8]);
            world.cut.clear();
            for _ in 0..n {
                let (a, b) = (world.rng.gen_range(0..n), world.rng.gen_range(0..n));
                world.cut_link(a, b);
            }
            world.run_for(8000);
        }
        world.heal();
        let id = world.submit(0, b"end");
        world.run_until(RECOVERY, "decision", |w| w.everyone_decided(&[id]));
    });
}

#[test]
fn the_same_seed_gives_the_same_run() {
    let run = |seed| {
        let mut world = World::new(4, 1, 0, Behavior::Everything, seed);
        world.network = Network::BAD;
        world.crash_rate = 0.002;
        for i in 0..5 {
            world.submit(i % 3, &[i as u8]);
            world.run_for(5000);
        }
        (world.trace, world.chain.clone())
    };
    assert_eq!(run(11), run(11));
    assert_ne!(run(11).0, run(12).0);
}

/// Checks the checker: the same crashes with a record that does not survive
/// must be caught.
#[test]
fn a_lost_voting_record_is_detected() {
    let caught = (0..200).any(|seed| {
        let mut world = World::new(4, 1, 0, Behavior::Everything, seed);
        world.crash_rate = 0.05;
        world.nodes[0].forgetful = true;
        world.nodes[1].forgetful = true;
        for i in 0..4 {
            world.submit(2, &[i]);
            let end = world.now + 5000;
            while world.violation.is_none() && world.now < end {
                let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    world.run_for(500);
                }));
                if failed.is_err() {
                    break;
                }
            }
        }
        world.violation.is_some()
    });
    assert!(caught, "no run noticed the lost records");
}

fn approved(world: &World, signers: &[usize], change: MembershipChange) -> Reconfigure {
    let engine = world.nodes[0].engine.as_ref().unwrap();
    Reconfigure {
        epoch: engine.progress().validators.epoch,
        change,
        approvals: signers
            .iter()
            .map(|i| {
                let engine = world.nodes[*i].engine.as_ref().unwrap();
                engine.approve(&change).unwrap()
            })
            .collect(),
    }
}

#[test]
fn a_learner_joins_replaces_and_leaves() {
    let mut world = World::new(4, 0, 2, Behavior::Silent, 9);
    let id = world.submit(5, b"from a learner");
    world.run_until(20_000, "decision", |w| w.everyone_decided(&[id]));

    // Node 4 joins, then node 5 takes the place of node 0.
    let steps = [
        (MembershipChange::Add(key(4).id()), vec![0, 1, 2, 4], 5),
        (
            MembershipChange::Replace {
                old: key(0).id(),
                new: key(5).id(),
            },
            vec![1, 2, 3, 4, 5],
            5,
        ),
        (MembershipChange::Remove(key(1).id()), vec![2, 3, 4, 5], 4),
    ];
    for (epoch, (change, signers, size)) in steps.into_iter().enumerate() {
        let change = approved(&world, &signers, change);
        world.submit_reconfigure(2, change);
        world.run_until(60_000, "new epoch", |w| {
            w.correct().iter().all(|i| {
                let progress = w.nodes[*i].engine.as_ref().unwrap().progress();
                progress.validators.epoch == epoch as u64 + 1 && progress.validators.len() == size
            })
        });
        let id = world.submit(0, &[epoch as u8]);
        world.run_until(60_000, "decision", |w| w.everyone_decided(&[id]));
    }
    // The old validators are gone; the new ones carry the cluster alone.
    world.partition(&[&[2, 3, 4, 5], &[0, 1]]);
    let id = world.submit(4, b"new validators only");
    world.run_until(60_000, "decision", |w| {
        (2..6).all(|i| w.has_decided(i, &[id]))
    });
    // A restart replays the membership changes from the store.
    for i in 0..6 {
        world.crash(i);
    }
    world.heal();
    let id = world.submit(5, b"after restart");
    world.run_until(60_000, "decision", |w| w.everyone_decided(&[id]));
}

#[test]
fn membership_changes_survive_chaos() {
    for_seeds(0..20, |seed| {
        let mut world = World::new(4, 0, 1, Behavior::Silent, seed);
        let change = approved(
            &world,
            &[0, 1, 2, 4],
            MembershipChange::Replace {
                old: key(3).id(),
                new: key(4).id(),
            },
        );
        world.network = Network::BAD;
        world.submit_reconfigure(1, change.clone());
        world.crash_rate = 0.01;
        for i in 0..4 {
            world.submit(i, &[i as u8]);
            world.run_for(6000);
        }
        world.heal();
        if world.nodes[1]
            .engine
            .as_ref()
            .unwrap()
            .progress()
            .validators
            .epoch
            == 0
        {
            world.submit_reconfigure(1, change);
        }
        let id = world.submit(4, b"end");
        world.run_until(RECOVERY, "decision", |w| {
            w.everyone_decided(&[id])
                && w.correct().iter().all(|i| {
                    let progress = w.nodes[*i].engine.as_ref().unwrap().progress();
                    progress.validators.epoch == 1
                })
        });
    });
}

#[test]
fn a_second_copy_of_a_key_is_stopped() {
    // Node 3's twin has the same key and its own, older record.
    let mut world = World::new(4, 0, 1, Behavior::Silent, 10);
    world.partition(&[&[0, 1, 2, 3], &[4]]);
    let ids: Vec<_> = (0..4)
        .map(|i| {
            let id = world.submit(0, &[i]);
            world.run_until(20_000, "decision", |w| w.has_decided(0, &[id]));
            id
        })
        .collect();
    world.crash(4);
    world.nodes[4].key = key(3);
    world.crash(3);
    world.cut.clear();
    world.boot(4);
    world.run_for(10_000);
    assert_eq!(world.nodes[4].halted, Some(HaltReason::KeyUsedElsewhere));
    assert!((0..3).all(|i| world.has_decided(i, &ids)));
}
