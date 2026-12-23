//! Bounded check of the voting rules chosen in `docs/bft-engine-design.ja.md`.
//!
//! This is a model, not an engine: no networking, signatures or timers. It
//! explores every reachable state of the correct validators for one height and
//! asks whether two different values can both gather a commit quorum.
//!
//! The model gives the adversary more than the protocol does, so a passing
//! check covers every schedule within the bounds:
//!
//! - Byzantine validators have always sent every vote, for every value.
//! - Any proposal, fresh or re-proposed, is available in every round.
//! - A correct validator may skip forward to any later round at any time.
//!   Voting nil adds no votes, so skipping covers it too.
//!
//! It says nothing about liveness, and nothing beyond the bounds below.

use std::collections::HashSet;

const VALUES: [u8; 2] = [0, 1];
const MAX_ROUNDS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Step {
    Propose,
    Prevote,
    Precommit,
}

/// What one correct validator remembers and has sent. The vote fields are bit
/// sets indexed by round, so that a forgetful validator can vote twice.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Validator {
    round: usize,
    step: Step,
    lock: Option<(usize, u8)>,
    prevotes: [u8; MAX_ROUNDS],
    precommits: [u8; MAX_ROUNDS],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Restart {
    /// The safety record is durable, so a restart changes nothing.
    Durable,
    /// The lock is lost but the last vote is remembered.
    ForgetsLock,
    /// The last vote of the round is lost but the lock is remembered.
    ForgetsVote,
}

struct Model {
    correct: usize,
    byzantine: usize,
    quorum: usize,
    rounds: usize,
    restart: Restart,
}

impl Model {
    fn new(n: usize, f: usize, quorum: usize, rounds: usize) -> Self {
        assert!(rounds <= MAX_ROUNDS);
        Self {
            correct: n - f,
            byzantine: f,
            quorum,
            rounds,
            restart: Restart::Durable,
        }
    }

    fn has_quorum(&self, votes: impl Iterator<Item = u8>, value: u8) -> bool {
        votes.filter(|v| v & (1 << value) != 0).count() + self.byzantine >= self.quorum
    }

    fn prevote_quorum(&self, state: &[Validator], round: usize, value: u8) -> bool {
        self.has_quorum(state.iter().map(|v| v.prevotes[round]), value)
    }

    fn committed(&self, state: &[Validator], value: u8) -> bool {
        (0..self.rounds).any(|r| self.has_quorum(state.iter().map(|v| v.precommits[r]), value))
    }

    /// The prevote rule: vote for a fresh proposal unless locked on another
    /// value, or for a re-proposal whose prevote quorum is at least as recent
    /// as the lock.
    fn may_prevote(&self, state: &[Validator], me: &Validator, value: u8) -> bool {
        let Some((locked_round, locked_value)) = me.lock else {
            return true;
        };
        locked_value == value
            || (locked_round..me.round).any(|vr| self.prevote_quorum(state, vr, value))
    }

    fn successors(&self, state: &[Validator]) -> Vec<Vec<Validator>> {
        let mut next = Vec::new();
        for (i, me) in state.iter().enumerate() {
            let mut push = |changed: Validator| {
                let mut s = state.to_vec();
                s[i] = changed;
                s.sort_unstable(); // Correct validators are interchangeable.
                next.push(s);
            };
            for value in VALUES {
                if me.step == Step::Propose && self.may_prevote(state, me, value) {
                    let mut v = *me;
                    v.prevotes[v.round] |= 1 << value;
                    v.step = Step::Prevote;
                    push(v);
                }
                if me.step == Step::Prevote && self.prevote_quorum(state, me.round, value) {
                    let mut v = *me;
                    v.precommits[v.round] |= 1 << value;
                    v.lock = Some((v.round, value));
                    v.step = Step::Precommit;
                    push(v);
                }
            }
            for round in me.round + 1..self.rounds {
                push(Validator {
                    round,
                    step: Step::Propose,
                    ..*me
                });
            }
            match self.restart {
                Restart::Durable => {}
                Restart::ForgetsLock => push(Validator { lock: None, ..*me }),
                Restart::ForgetsVote => push(Validator {
                    step: Step::Propose,
                    ..*me
                }),
            }
        }
        next
    }

    /// Whether every reachable state commits at most one value.
    fn agreement_holds(&self) -> bool {
        let start = vec![
            Validator {
                round: 0,
                step: Step::Propose,
                lock: None,
                prevotes: [0; MAX_ROUNDS],
                precommits: [0; MAX_ROUNDS],
            };
            self.correct
        ];
        let mut seen = HashSet::from([start.clone()]);
        let mut todo = vec![start];
        let mut some_commit = false;
        while let Some(state) = todo.pop() {
            let commits = VALUES.map(|value| self.committed(&state, value));
            if commits == [true, true] {
                return false;
            }
            some_commit |= commits.contains(&true);
            for s in self.successors(&state) {
                if seen.insert(s.clone()) {
                    todo.push(s);
                }
            }
        }
        assert!(some_commit, "the model never commits, so it checks nothing");
        true
    }
}

fn faults(n: usize) -> usize {
    (n - 1) / 3
}

#[test]
fn agreement_holds_with_n_minus_f_quorum() {
    for (n, rounds) in [(4, 3), (5, 2), (6, 2), (7, 2)] {
        let f = faults(n);
        assert!(
            Model::new(n, f, n - f, rounds).agreement_holds(),
            "n={n} f={f}"
        );
    }
}

#[test]
fn agreement_breaks_with_more_than_a_third_byzantine() {
    assert!(!Model::new(3, 1, 2, 1).agreement_holds());
    assert!(!Model::new(4, 2, 3, 1).agreement_holds());
}

/// `2f + 1` is only the right quorum when `n = 3f + 1`.
#[test]
fn agreement_breaks_with_2f_plus_1_quorum_when_n_is_5() {
    assert!(!Model::new(5, 1, 3, 1).agreement_holds());
}

#[test]
fn agreement_needs_the_safety_record_to_survive_restarts() {
    for restart in [Restart::ForgetsLock, Restart::ForgetsVote] {
        let model = Model {
            restart,
            ..Model::new(4, 1, 3, 2)
        };
        assert!(!model.agreement_holds());
    }
}
