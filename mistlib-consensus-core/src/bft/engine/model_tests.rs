//! Exhaustive exploration of the real engine, one validator at a time.
//!
//! `tests/bft_voting_model.rs` shows that a cluster agrees if every correct
//! validator follows the voting rules. This module closes the gap to the
//! implementation: it feeds one real [`Engine`] every order of proposals,
//! votes, timeouts and crashes within the bounds below and checks every
//! signature against those same rules. The other three validators have no
//! rules at all, so their messages cover any Byzantine behavior.
//!
//! What keeps this finite: one height, two values, a bounded number of rounds,
//! and prevotes delivered in the groupings that can change a decision (a full
//! quorum, or a pair that needs this validator's own vote or lets it skip a
//! round). Timeouts may fire at any moment, whether armed or not, which covers
//! nil and split votes: those only ever lead to a timeout. States in which one
//! round has prevote quorums for both values are left out, because that takes
//! more than `f` faults.

use super::*;
use std::hash::{Hash, Hasher as _};

const VALUES: usize = 2;
const CLUSTER: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Proposal(u32, usize, Option<u32>),
    /// A complete quorum of the others, accepted as a unit.
    Quorum(VoteKind, u32, usize),
    /// Two prevotes for a value: a quorum only together with our own.
    Pair(u32, usize),
    Timeout(TimerKind, u32),
}

/// A vote as the rules see it: round, kind and value (`None` for nil).
type Slot = (u32, VoteKind);

#[derive(Clone)]
struct State {
    engine: Engine,
    /// What a restart would read.
    stored: SafetyRecord,
    signed: BTreeMap<Slot, Option<BlockId>>,
    delivered: BTreeSet<(Slot, usize, BlockId)>,
    path: Vec<Action>,
}

struct Explorer {
    keys: Vec<ValidatorKey>,
    genesis: Genesis,
    blocks: Vec<Block>,
    ids: Vec<BlockId>,
    rounds: u32,
    restarts: bool,
    /// Whether precommit quorums are part of the exploration.
    decisions: bool,
}

impl Explorer {
    fn new(rounds: u32, restarts: bool, decisions: bool) -> Self {
        assert!(rounds < CLUSTER as u32, "the observed node must not lead");
        let mut keys: Vec<_> = (0..CLUSTER as u8)
            .map(|i| ValidatorKey::from_seed(&[i + 1; 32]))
            .collect();
        keys.sort_by_key(ValidatorKey::id);
        let genesis = Genesis::new("model", keys.iter().map(ValidatorKey::id).collect()).unwrap();
        let blocks: Vec<_> = (0..VALUES as u8)
            .map(|i| Block {
                height: 1,
                epoch: 0,
                parent: genesis.root(),
                payload: Payload::Commands(vec![Command {
                    nonce: [i; 16],
                    data: vec![i],
                }]),
            })
            .collect();
        Self {
            ids: blocks.iter().map(|b| b.id(&genesis.cluster)).collect(),
            keys,
            genesis,
            blocks,
            rounds,
            restarts,
            decisions,
        }
    }

    fn boot(&self, safety: SafetyRecord) -> Engine {
        let mut engine = Engine::new(
            self.keys[0].clone(),
            BftConfig::default(),
            Arc::new(AcceptAll),
            Recovered {
                tip: Tip::genesis(&self.genesis),
                safety,
                committed_ids: HashSet::new(),
            },
        );
        engine.peers.insert("peer".into(), Peer::default());
        engine
    }

    fn actions(&self) -> Vec<Action> {
        let mut actions = Vec::new();
        for round in 0..self.rounds {
            for value in 0..VALUES {
                actions.push(Action::Proposal(round, value, None));
                // `round` itself is an invalid justification.
                actions.extend((0..=round).map(|vr| Action::Proposal(round, value, Some(vr))));
            }
            for value in 0..VALUES {
                actions.push(Action::Quorum(VoteKind::Prevote, round, value));
                actions.push(Action::Pair(round, value));
                if self.decisions {
                    actions.push(Action::Quorum(VoteKind::Precommit, round, value));
                }
            }
            for kind in [TimerKind::Propose, TimerKind::Prevote, TimerKind::Precommit] {
                actions.push(Action::Timeout(kind, round));
            }
        }
        actions
    }

    fn message(&self, action: Action) -> Option<Message> {
        let cluster = &self.genesis.cluster;
        let votes = |voters: std::ops::Range<usize>, kind, round, value: usize| -> Vec<Vote> {
            let (at, block) = ((0, 1, round), Some(self.ids[value]));
            voters
                .map(|voter| Vote::sign_unchecked(cluster, &self.keys[voter], kind, at, block))
                .collect()
        };
        Some(match action {
            Action::Proposal(round, value, valid_round) => {
                let leader = &self.keys[(1 + round as usize) % CLUSTER];
                assert_eq!(leader.id(), self.genesis.validators.proposer(1, round));
                let block = self.blocks[value].clone();
                Message::Proposal(Proposal::sign_unchecked(
                    cluster,
                    leader,
                    round,
                    valid_round,
                    block,
                ))
            }
            Action::Quorum(kind, round, value) => {
                Message::Quorum(votes(1..CLUSTER, kind, round, value))
            }
            Action::Pair(round, value) => {
                Message::Votes(votes(1..CLUSTER - 1, VoteKind::Prevote, round, value))
            }
            Action::Timeout(..) => return None,
        })
    }

    /// Whether a quorum for the value exists among everything delivered,
    /// counting each voter for every value it ever voted for.
    fn quorum(&self, state: &State, round: u32, kind: VoteKind, id: BlockId) -> bool {
        let others = (1..CLUSTER)
            .filter(|voter| state.delivered.contains(&((round, kind), *voter, id)))
            .count();
        let own = state.signed.get(&(round, kind)) == Some(&Some(id));
        others + usize::from(own) >= self.genesis.validators.quorum()
    }

    /// The rules of the abstract model, applied to one signature.
    fn check_vote(&self, state: &State, vote: &Vote) -> Result<(), String> {
        let slot = (vote.round, vote.kind);
        if let Some(earlier) = state.signed.get(&slot) {
            return if *earlier == vote.block {
                Ok(())
            } else {
                Err("two votes in one round".into())
            };
        }
        if state.signed.keys().any(|earlier| *earlier > slot) {
            return Err("a vote in an earlier round or step".into());
        }
        let Some(id) = vote.block else {
            return Ok(());
        };
        match vote.kind {
            VoteKind::Prevote => {
                // The lock is the last block this validator precommitted.
                let lock = state
                    .signed
                    .iter()
                    .rev()
                    .find_map(|((round, kind), block)| {
                        (*kind == VoteKind::Precommit).then_some((*round, (*block)?))
                    });
                if let Some((locked_round, locked)) = lock {
                    let released = (locked_round..vote.round)
                        .any(|r| self.quorum(state, r, VoteKind::Prevote, id));
                    if locked != id && !released {
                        return Err("a prevote against the lock".into());
                    }
                }
            }
            VoteKind::Precommit => {
                if !self.quorum(state, vote.round, VoteKind::Prevote, id) {
                    return Err("a precommit without a prevote quorum".into());
                }
            }
        }
        Ok(())
    }

    /// Applies effects in order. Returns the state after every write as well,
    /// because a crash may strike right behind each of them.
    fn apply(&self, state: &mut State, effects: Vec<Effect>) -> Result<Vec<State>, String> {
        let mut crashes = Vec::new();
        for effect in effects {
            match effect {
                Effect::Persist(record) => {
                    if let Some((stored, _)) = &record.decided {
                        let id = stored.committed.block.id(&self.genesis.cluster);
                        let backed = (0..self.rounds)
                            .any(|r| self.quorum(state, r, VoteKind::Precommit, id));
                        if !backed {
                            return Err("a decision without a precommit quorum".into());
                        }
                        return Ok(crashes); // The next height starts afresh.
                    }
                    state.stored = record.safety;
                    if self.restarts {
                        crashes.push(state.clone());
                    }
                }
                Effect::Broadcast(Message::Votes(votes)) => {
                    for vote in votes {
                        if state.stored.vote(vote.kind) != Some(&vote) {
                            return Err("a vote left before it was stored".into());
                        }
                        self.check_vote(state, &vote)?;
                        state.signed.insert((vote.round, vote.kind), vote.block);
                    }
                }
                // Two commit quorums need more faults than tolerated. Stopping
                // is right, and there is nothing to explore after it.
                Effect::Halted(HaltReason::ConflictingDecision { .. }) => {}
                Effect::Halted(reason) => return Err(format!("halted: {reason}")),
                _ => {}
            }
        }
        Ok(crashes)
    }

    fn restart(&self, mut state: State) -> Result<State, String> {
        if !state.stored.is_consistent() {
            return Err("a stored record that a restart would refuse".into());
        }
        state.engine = self.boot(state.stored.clone());
        let effects = state.engine.start();
        self.apply(&mut state, effects)?;
        Ok(state)
    }

    fn deliver(
        &self,
        from: &State,
        action: Action,
        message: &Option<Message>,
    ) -> Result<Vec<State>, String> {
        let mut state = from.clone();
        state.path.push(action);
        let input = match message.clone() {
            Some(message) => {
                let votes: &[Vote] = match &message {
                    Message::Votes(votes) | Message::Quorum(votes) => votes,
                    _ => &[],
                };
                for vote in votes {
                    let voter = self.keys.iter().position(|k| k.id() == vote.voter).unwrap();
                    if let Some(id) = vote.block {
                        state.delivered.insert(((vote.round, vote.kind), voter, id));
                    }
                }
                Input::Received {
                    from: NodeId("peer".into()),
                    message,
                }
            }
            None => {
                let Action::Timeout(kind, round) = action else {
                    unreachable!()
                };
                Input::Timer(TimerId::Round {
                    kind,
                    height: 1,
                    round,
                })
            }
        };
        let effects = state.engine.step(input);
        let crashes = self.apply(&mut state, effects)?;
        let mut next: Vec<_> = crashes
            .into_iter()
            .map(|crashed| self.restart(crashed))
            .collect::<Result<_, _>>()?;
        if state.engine.tip.height == 0 && state.engine.halted.is_none() {
            if self.restarts {
                next.push(self.restart(state.clone())?);
            }
            next.push(state);
        }
        Ok(next)
    }

    /// Explores everything reachable within `depth` actions after `prefix`
    /// and shows each new state to `visit`. Fails on the first broken rule.
    fn explore(
        &self,
        prefix: &[Action],
        depth: usize,
        mut visit: impl FnMut(&State),
    ) -> Result<(), String> {
        let safety = SafetyRecord::new(self.genesis.cluster, 0, 1);
        let mut start = State {
            engine: self.boot(safety.clone()),
            stored: safety,
            signed: BTreeMap::new(),
            delivered: BTreeSet::new(),
            path: Vec::new(),
        };
        let actions: Vec<_> = self
            .actions()
            .into_iter()
            .map(|action| (action, self.message(action)))
            .collect();
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
        for action in prefix {
            let reached = self.deliver(&start, *action, &self.message(*action))?;
            start = reached
                .into_iter()
                .last()
                .ok_or("the prefix ends the height")?;
        }
        let mut seen = HashSet::from([fingerprint(&start)]);
        let mut frontier = vec![start];
        for level in 0..depth {
            let share = frontier.len().div_ceil(threads);
            let known = &seen;
            let actions = &actions;
            let found: Vec<_> = std::thread::scope(|scope| {
                let workers: Vec<_> = frontier
                    .chunks(share)
                    .map(|states| scope.spawn(move || self.expand(states, actions, known)))
                    .collect();
                workers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            let mut next = Vec::new();
            for states in found {
                for (print, state) in states? {
                    if seen.insert(print) {
                        visit(&state);
                        next.push(state);
                    }
                }
            }
            frontier = next;
            println!("depth {}: {} new states", level + 1, frontier.len());
            if frontier.is_empty() {
                println!("complete");
                break;
            }
        }
        Ok(())
    }

    fn expand(
        &self,
        states: &[State],
        actions: &[(Action, Option<Message>)],
        known: &HashSet<u128>,
    ) -> Result<HashMap<u128, State>, String> {
        let mut found = HashMap::new();
        for state in states {
            for (action, message) in actions {
                let reached = self
                    .deliver(state, *action, message)
                    .map_err(|rule| format!("{rule} after {:?} then {action:?}", state.path))?;
                for state in reached {
                    // Rounds beyond the bound are out of scope.
                    if state.engine.round < self.rounds && self.is_possible(&state) {
                        let print = fingerprint(&state);
                        if !known.contains(&print) {
                            found.entry(print).or_insert(state);
                        }
                    }
                }
            }
        }
        Ok(found)
    }

    fn is_possible(&self, state: &State) -> bool {
        (0..self.rounds).all(|round| {
            let quorums = self
                .ids
                .iter()
                .filter(|id| self.quorum(state, round, VoteKind::Prevote, **id));
            quorums.count() <= 1
        })
    }
}

fn fingerprint(state: &State) -> u128 {
    let engine = &state.engine;
    let mut blocks: Vec<_> = engine.blocks.keys().collect();
    blocks.sort_unstable();
    let mut halves = [0u64; 2];
    for (salt, half) in halves.iter_mut().enumerate() {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        salt.hash(&mut hasher);
        (engine.round, engine.step, engine.active).hash(&mut hasher);
        (&engine.record, &engine.valid, &engine.entry).hash(&mut hasher);
        (&engine.rounds, &engine.ahead, &blocks).hash(&mut hasher);
        (&state.stored, &state.signed, &state.delivered).hash(&mut hasher);
        *half = hasher.finish();
    }
    u128::from(halves[0]) << 64 | u128::from(halves[1])
}

fn check(explorer: Explorer, depth: usize) {
    explorer.explore(&[], depth, |_| {}).unwrap();
}

#[test]
fn every_order_of_two_rounds_follows_the_rules() {
    check(Explorer::new(2, false, false), 5);
}

#[test]
fn crashes_at_every_write_change_nothing() {
    check(Explorer::new(2, true, true), 3);
}

#[test]
fn a_lock_holds_until_a_newer_quorum_releases_it() {
    let explorer = Explorer::new(3, true, false);
    let [first, second] = [explorer.ids[0], explorer.ids[1]];
    let lock = [
        Action::Proposal(0, 0, None),
        Action::Quorum(VoteKind::Prevote, 0, 0),
    ];
    let mut prevotes = BTreeSet::new();
    let visit = |state: &State| {
        if state.signed.get(&(0, VoteKind::Precommit)) == Some(&Some(first)) {
            prevotes.extend(state.signed.iter().filter_map(|((round, kind), block)| {
                (*kind == VoteKind::Prevote).then_some((*round, *block))
            }));
        }
    };
    explorer.explore(&lock, 4, visit).unwrap();
    assert!(prevotes.contains(&(1, Some(first))));
    assert!(
        prevotes.contains(&(2, Some(second))),
        "the released lock was never used"
    );
    assert!(
        !prevotes.contains(&(1, Some(second))),
        "round 1 has no newer quorum to release it"
    );
}

/// Deeper searches, for changes to the voting rules. Run them one at a time;
/// each keeps its states in memory and needs several gigabytes:
/// `cargo test --release -p mistlib-consensus-core --features bft --lib model_tests::deep -- --ignored --test-threads 1`
#[test]
#[ignore = "needs gigabytes of memory; run with --release"]
fn deep_two_rounds() {
    check(Explorer::new(2, false, false), 7);
}

#[test]
#[ignore = "needs gigabytes of memory; run with --release"]
fn deep_two_rounds_with_crashes() {
    check(Explorer::new(2, true, true), 4);
}

#[test]
#[ignore = "needs gigabytes of memory; run with --release"]
fn deep_three_rounds_with_crashes() {
    check(Explorer::new(3, true, false), 4);
}
