//! Synthetic client: creates commands, hands them to whichever node may
//! propose, and hands them out again when they do not commit.

use std::collections::VecDeque;

/// Commands made up by faulty nodes carry this bit.
pub const EVIL: u64 = 1 << 63;

pub fn encode(id: u64, payload: usize) -> Vec<u8> {
    let mut bytes = vec![0; payload.max(8)];
    bytes[..8].copy_from_slice(&id.to_le_bytes());
    bytes
}

pub fn decode(command: &[u8]) -> u64 {
    command
        .get(..8)
        .map_or(u64::MAX, |b| u64::from_le_bytes(b.try_into().unwrap()))
}

#[derive(Clone, Copy, Debug)]
pub enum Load {
    /// Always keep this many commands outstanding.
    Closed(usize),
    /// Create this many commands per second, regardless of progress.
    Open(u64),
}

pub struct Client {
    load: Load,
    payload: usize,
    retry_us: u64,
    /// Per command: creation time, last hand-out time, committed anywhere.
    commands: Vec<(u64, Option<u64>, bool)>,
    waiting: VecDeque<u64>,
    outstanding: usize,
    first_open: usize,
}

impl Client {
    pub fn new(load: Load, payload: usize, retry_us: u64) -> Self {
        Self {
            load,
            payload,
            retry_us,
            commands: Vec::new(),
            waiting: VecDeque::new(),
            outstanding: 0,
            first_open: 0,
        }
    }

    pub fn created_at(&self, id: u64) -> u64 {
        self.commands[id as usize].0
    }

    /// Commands that nobody took yet.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    fn create(&mut self, at: u64) {
        self.waiting.push_back(self.commands.len() as u64);
        self.commands.push((at, None, false));
        self.outstanding += 1;
    }

    /// Creates the commands due by `now` and re-queues the ones that were
    /// handed out long ago without committing.
    pub fn tick(&mut self, now: u64) {
        match self.load {
            Load::Closed(window) => {
                while self.outstanding < window {
                    self.create(now);
                }
            }
            Load::Open(rate) => {
                while self.commands.len() as u64 * 1_000_000 / rate <= now {
                    self.create(self.commands.len() as u64 * 1_000_000 / rate);
                }
            }
        }
        while self.commands.get(self.first_open).is_some_and(|c| c.2) {
            self.first_open += 1;
        }
        for (i, (_, handed, done)) in self.commands.iter_mut().enumerate().skip(self.first_open) {
            if !*done && handed.is_some_and(|t| t + self.retry_us <= now) {
                *handed = None;
                self.waiting.push_back(i as u64);
            }
        }
    }

    pub fn take(&mut self, now: u64, max: usize) -> Vec<Vec<u8>> {
        let mut batch = Vec::new();
        while batch.len() < max {
            let Some(id) = self.waiting.pop_front() else {
                break;
            };
            let command = &mut self.commands[id as usize];
            if !command.2 {
                command.1 = Some(now);
                batch.push(encode(id, self.payload));
            }
        }
        batch
    }

    /// Records the first commit of `id` anywhere.
    pub fn committed(&mut self, id: u64, now: u64) {
        let command = &mut self.commands[id as usize];
        if !command.2 {
            command.2 = true;
            self.outstanding -= 1;
            if matches!(self.load, Load::Closed(_)) {
                self.create(now);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_loop_replaces_committed_and_retries_lost_commands() {
        let mut client = Client::new(Load::Closed(2), 16, 100);
        client.tick(0);
        let batch = client.take(0, 8);
        assert_eq!(batch.iter().map(|c| decode(c)).collect::<Vec<_>>(), [0, 1]);
        client.committed(0, 50);
        client.committed(0, 60); // A second node committing changes nothing.
        assert_eq!(decode(&client.take(50, 8)[0]), 2);
        client.tick(100);
        let retried = client.take(100, 8);
        assert_eq!(retried.iter().map(|c| decode(c)).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn open_loop_ignores_progress() {
        let mut client = Client::new(Load::Open(100), 16, 1_000_000);
        client.tick(95_000);
        assert_eq!(client.take(95_000, 100).len(), 10);
        assert_eq!(client.created_at(9), 90_000);
    }
}
