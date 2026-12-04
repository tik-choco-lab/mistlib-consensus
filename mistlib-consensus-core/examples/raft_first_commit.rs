use std::collections::VecDeque;

use mistlib_consensus_core::{Event, LogEntry, MemoryStorage, NodeId, Output, RaftState};

fn first_commit(show_quorum: bool) -> [(NodeId, Vec<LogEntry>); 3] {
    let ids = ["1", "2", "3"].map(|id| NodeId(id.into()));
    let mut nodes = ids.clone().map(|id| {
        let peers = ids.iter().filter(|peer| **peer != id).cloned().collect();
        RaftState::new(id, peers, MemoryStorage::new())
    });
    let mut applied = ids.clone().map(|id| (id, Vec::new()));

    let mut deliver = |event, reachable, applied: &mut [(NodeId, Vec<LogEntry>)]| {
        let mut pending = VecDeque::from([(0, event)]);
        // Bound each round so a message loop fails the demonstration.
        for _ in 0..64 {
            let Some((recipient, event)) = pending.pop_front() else {
                return;
            };
            for output in nodes[recipient].step(event) {
                match output {
                    Output::SendMessage { to, msg } => {
                        let target = ids.iter().position(|id| *id == to).unwrap();
                        if target >= reachable {
                            continue;
                        }
                        pending.push_back((
                            target,
                            Event::Message {
                                from: ids[recipient].clone(),
                                msg,
                            },
                        ));
                    }
                    Output::ApplyCommitted { entries } => applied[recipient].1.extend(entries),
                    _ => {}
                }
            }
        }
        assert!(
            pending.is_empty(),
            "event delivery exceeded the round limit"
        );
    };

    // Trigger node 1's election and deliver all votes before proposing.
    deliver(Event::ElectionTimeout, 3, &mut applied);
    let reachable = if show_quorum { 1 } else { 3 };
    deliver(
        Event::ClientPropose {
            command: b"hello".to_vec(),
        },
        reachable,
        &mut applied,
    );
    if show_quorum {
        deliver(Event::HeartbeatTimeout, 1, &mut applied);
        assert!(applied.iter().all(|(_, entries)| entries.is_empty()));
        println!("Waiting for peers: 1 of 3 nodes reachable, no command applied");

        // Restore node 2 and let the leader retry replication.
        deliver(Event::HeartbeatTimeout, 2, &mut applied);
    }
    // Tell followers how far the leader committed after receiving their replies.
    deliver(
        Event::HeartbeatTimeout,
        if show_quorum { 2 } else { 3 },
        &mut applied,
    );
    if show_quorum {
        let [(_, leader), (_, follower), (_, unavailable)] = &applied;
        assert_eq!(leader, follower);
        assert_eq!(leader.len(), 1);
        assert_eq!(leader[0].command, b"hello");
        assert!(unavailable.is_empty());
    }
    applied
}

fn main() {
    let show_quorum = std::env::args().any(|arg| arg == "--quorum");
    for (id, entries) in first_commit(show_quorum) {
        for entry in entries {
            println!(
                "node {} applied #{} {}",
                id.0,
                entry.index,
                String::from_utf8_lossy(&entry.command)
            );
        }
    }
}

#[test]
fn all_three_nodes_apply_the_same_command() {
    let [(_, leader), (_, follower_one), (_, follower_two)] = first_commit(false);
    assert_eq!(leader, follower_one);
    assert_eq!(leader, follower_two);
    assert_eq!(leader.len(), 1);
    assert_eq!(leader[0].index, 1);
    assert_eq!(leader[0].command, b"hello");
}
