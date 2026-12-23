//! Property tests: proptest picks the cluster, the faults and the schedule,
//! and shrinks any failure to a small one.

use crate::adversary::Behavior;
use crate::world::{Network, World};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Action {
    Submit(usize),
    Crash { node: usize, down_ms: u64 },
    Partition(u8),
    CutLink(usize, usize),
    Mend,
    Wait(u64),
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        3 => (0..8usize).prop_map(Action::Submit),
        2 => (0..8usize, 1..8000u64).prop_map(|(node, down_ms)| Action::Crash { node, down_ms }),
        1 => any::<u8>().prop_map(Action::Partition),
        1 => (0..8usize, 0..8usize).prop_map(|(a, b)| Action::CutLink(a, b)),
        1 => Just(Action::Mend),
        4 => (1..6000u64).prop_map(Action::Wait),
    ]
}

fn network() -> impl Strategy<Value = Network> {
    (1..100u64, 0..4000u64, 0.0..0.5f64, 0.0..0.3f64).prop_map(|(min, extra, drop, duplicate)| {
        Network {
            min_delay: min,
            max_delay: min + extra,
            drop,
            duplicate,
        }
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, failure_persistence: None, ..ProptestConfig::default() })]

    /// Whatever happens before, correct nodes never disagree or vote twice
    /// (checked by `World`), and once the network is timely they decide.
    #[test]
    fn any_schedule_is_safe_and_recovers(
        n in 4..=7usize,
        all_faulty in any::<bool>(),
        behavior in prop::sample::select(Behavior::ALL.to_vec()),
        network in network(),
        crash_rate in prop_oneof![Just(0.0), 0.0..0.02f64],
        seed in any::<u64>(),
        actions in prop::collection::vec(action(), 1..25),
    ) {
        let f = if all_faulty { (n - 1) / 3 } else { 0 };
        let mut world = World::new(n, f, 0, behavior, seed);
        world.network = network;
        world.crash_rate = crash_rate;
        let correct = n - f;
        for action in actions {
            match action {
                Action::Submit(i) => { world.submit(i % correct, b"command"); }
                Action::Crash { node, down_ms } => {
                    world.crash(node % correct);
                    world.restart_after(node % correct, down_ms);
                }
                Action::Partition(mask) => {
                    let (a, b): (Vec<_>, Vec<_>) = (0..n).partition(|i| mask & 1 << i != 0);
                    world.partition(&[&a, &b]);
                }
                Action::CutLink(a, b) => world.cut_link(a % n, b % n),
                Action::Mend => world.cut.clear(),
                Action::Wait(ms) => world.run_for(ms),
            }
        }
        world.heal();
        let id = world.submit(0, b"end");
        world.run_until(crate::RECOVERY, "decision", |w| w.everyone_decided(&[id]));
    }
}
