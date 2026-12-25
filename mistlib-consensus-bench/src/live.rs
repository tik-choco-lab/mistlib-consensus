//! Real-time run: one OS thread per node, encoded messages over in-process
//! channels, wall-clock timers. No network delay is added.

use crate::client::{decode, Client, Load};
use crate::engine::{crypto_ops, Act, Conduct, Engine, Factory, Setup, TIMER_SLOTS};
use crate::stats::{ms, peak_rss_kib, percentile, thread_cpu_ns, Row};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

pub struct Config {
    pub setup: Setup,
    pub load: Load,
    pub batch: usize,
    pub payload: usize,
    pub warmup_ms: u64,
    pub duration_ms: u64,
}

type Packet = (usize, Arc<[u8]>);

#[derive(Default)]
struct Totals {
    messages: u64,
    bytes: u64,
    signed: u64,
    verified: u64,
    cpu_ns: u64,
    commits: u64,
    persists: u64,
    persisted_bytes: u64,
    evidence: u64,
    halted: u64,
    log: Vec<u64>,
    latencies: Vec<u64>,
}

struct Node {
    me: usize,
    engine: Box<dyn Engine>,
    inbox: Receiver<Packet>,
    peers: Arc<Vec<Sender<Packet>>>,
    client: Arc<Mutex<Client>>,
    /// Commands nobody took yet. Saves the lock when there are none.
    waiting: Arc<AtomicUsize>,
    voters: usize,
    timers: [Option<Instant>; TIMER_SLOTS],
    origin: Instant,
    warmup_us: u64,
    batch: usize,
    totals: Totals,
}

impl Node {
    fn now(&self) -> u64 {
        self.origin.elapsed().as_micros() as u64
    }

    fn run(mut self, stop: &AtomicBool) -> Totals {
        let acts = self.engine.start();
        self.perform(acts);
        let mut base = None;
        while !stop.load(Ordering::Relaxed) {
            if base.is_none() && self.now() >= self.warmup_us {
                base = Some((crypto_ops(), thread_cpu_ns()));
            }
            let now = Instant::now();
            let due = (0..TIMER_SLOTS)
                .filter_map(|slot| Some((self.timers[slot]?, slot)))
                .min();
            let acts = match due {
                Some((at, slot)) if at <= now => {
                    self.timers[slot] = None;
                    self.engine.on_timer(slot)
                }
                _ => {
                    let idle = Duration::from_millis(50);
                    let wait = due.map_or(idle, |(at, _)| (at - now).min(idle));
                    match self.inbox.recv_timeout(wait) {
                        Ok((from, bytes)) => self.engine.on_message(from, &bytes),
                        Err(RecvTimeoutError::Timeout) => Vec::new(),
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
            };
            self.perform(acts);
        }
        if let Some(((signed, verified), cpu)) = base {
            let ops = crypto_ops();
            self.totals.signed = ops.0 - signed;
            self.totals.verified = ops.1 - verified;
            self.totals.cpu_ns = thread_cpu_ns() - cpu;
        }
        self.totals
    }

    fn perform(&mut self, acts: Vec<Act>) {
        let mut todo: std::collections::VecDeque<_> = acts.into();
        loop {
            while let Some(act) = todo.pop_front() {
                match act {
                    Act::Send { to, bytes, .. } => self.send(to, bytes),
                    Act::Broadcast { bytes, .. } => {
                        for step in 1..self.peers.len() {
                            let to = (self.me + step) % self.peers.len();
                            if self.me < self.voters || to < self.voters {
                                self.send(to, bytes.clone());
                            }
                        }
                    }
                    Act::SetTimer { slot, after_us } => {
                        self.timers[slot] = Some(Instant::now() + Duration::from_micros(after_us));
                    }
                    Act::Commit(entries) => self.commit(entries),
                    Act::Persisted { bytes } => {
                        if self.now() >= self.warmup_us {
                            self.totals.persists += 1;
                            self.totals.persisted_bytes += bytes as u64;
                        }
                    }
                    Act::Count("evidence") => self.totals.evidence += 1,
                    Act::Count("halted") => self.totals.halted += 1,
                    Act::Count(_) => {}
                    Act::WantCommands => {
                        let commands = self.take();
                        todo.extend(self.engine.propose(commands));
                    }
                }
            }
            if !self.engine.accepts_now() || self.waiting.load(Ordering::Relaxed) == 0 {
                return;
            }
            let commands = self.take();
            if commands.is_empty() {
                return;
            }
            todo.extend(self.engine.propose(commands));
        }
    }

    fn take(&self) -> Vec<Vec<u8>> {
        let mut client = self.client.lock().unwrap();
        let commands = client.take(self.now(), self.batch);
        self.waiting.store(client.waiting(), Ordering::Relaxed);
        commands
    }

    fn send(&mut self, to: usize, bytes: Arc<[u8]>) {
        if self.now() >= self.warmup_us {
            self.totals.messages += 1;
            self.totals.bytes += bytes.len() as u64;
        }
        let _ = self.peers[to].send((self.me, bytes));
    }

    fn commit(&mut self, entries: Vec<(u64, Vec<u8>)>) {
        let now = self.now();
        let mut client = self.client.lock().unwrap();
        for (_, command) in entries {
            let id = decode(&command);
            self.totals.log.push(id);
            client.committed(id, now);
            if now >= self.warmup_us {
                self.totals.commits += 1;
                self.totals.latencies.push(now - client.created_at(id));
            }
        }
        self.waiting.store(client.waiting(), Ordering::Relaxed);
    }
}

pub fn run(config: &Config) -> Result<Row, String> {
    let n = config.setup.n;
    let factory = Factory::new(config.setup.clone())?;
    let waiting = Arc::new(AtomicUsize::new(0));
    let mut client = Client::new(config.load, config.payload, 30_000_000);
    client.tick(0);
    let client = Arc::new(Mutex::new(client));
    let (senders, inboxes): (Vec<_>, Vec<_>) = (0..n).map(|_| channel()).unzip();
    let peers = Arc::new(senders);
    let stop = AtomicBool::new(false);
    let barrier = Barrier::new(n + 1);
    let origin = Instant::now();
    let warmup_us = config.warmup_ms * 1000;
    let end = Duration::from_millis(config.warmup_ms + config.duration_ms);

    let nodes: Vec<Totals> = std::thread::scope(|scope| {
        let handles: Vec<_> = inboxes
            .into_iter()
            .enumerate()
            .map(|(me, inbox)| {
                let node = Node {
                    me,
                    engine: factory.build(me, Conduct::Correct),
                    inbox,
                    peers: peers.clone(),
                    client: client.clone(),
                    waiting: waiting.clone(),
                    voters: config.setup.voters,
                    timers: [None; TIMER_SLOTS],
                    origin,
                    warmup_us,
                    batch: config.batch,
                    totals: Totals::default(),
                };
                let (stop, barrier) = (&stop, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    node.run(stop)
                })
            })
            .collect();
        barrier.wait();
        while origin.elapsed() < end {
            std::thread::sleep(Duration::from_millis(20));
            let now = origin.elapsed().as_micros() as u64;
            let mut client = client.lock().unwrap();
            client.tick(now);
            waiting.store(client.waiting(), Ordering::Relaxed);
        }
        stop.store(true, Ordering::Relaxed);
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let longest = nodes.iter().max_by_key(|t| t.log.len()).unwrap();
    let agree = nodes.iter().all(|t| longest.log.starts_with(&t.log));
    let mut latencies: Vec<u64> = nodes.iter().flat_map(|t| t.latencies.clone()).collect();
    latencies.sort_unstable();
    let sum = |f: fn(&Totals) -> u64| nodes.iter().map(f).sum::<u64>();
    let seconds = config.duration_ms as f64 / 1000.0;
    // Average over nodes: every node applies every command.
    let commands = sum(|t| t.commits) as f64 / n as f64;
    let per_command = |v: u64| {
        if commands > 0.0 {
            format!("{:.2}", v as f64 / commands)
        } else {
            String::new()
        }
    };

    let mut row = Row::default();
    row.push("mode", "live");
    row.push("engine", config.setup.kind.name());
    row.push("n", n);
    row.push("voters", config.setup.voters);
    let store = config.setup.store.as_ref().map_or("memory", |_| "file");
    row.push("store", store);
    row.push("load", format!("{:?}", config.load));
    row.push("batch", config.batch);
    row.push("payload", config.payload);
    row.push("duration_ms", config.duration_ms);
    row.push("commands", format!("{commands:.0}"));
    row.push("throughput_cps", format!("{:.1}", commands / seconds));
    row.push("p50_ms", ms(percentile(&latencies, 50.0)));
    row.push("p95_ms", ms(percentile(&latencies, 95.0)));
    row.push("p99_ms", ms(percentile(&latencies, 99.0)));
    row.push("msgs_per_cmd", per_command(sum(|t| t.messages)));
    row.push("bytes_per_cmd", per_command(sum(|t| t.bytes)));
    row.push("verify_per_cmd", per_command(sum(|t| t.verified)));
    row.push("persists_per_cmd", per_command(sum(|t| t.persists)));
    row.push(
        "persisted_bytes_per_cmd",
        per_command(sum(|t| t.persisted_bytes)),
    );
    row.push("cpu_us_per_cmd", per_command(sum(|t| t.cpu_ns) / 1000));
    let cores = sum(|t| t.cpu_ns) as f64 / 1e9 / seconds;
    row.push("cpu_cores", format!("{cores:.2}"));
    row.push("peak_rss_kib", peak_rss_kib());
    row.push("agree", agree);
    row.push("evidence", sum(|t| t.evidence));
    row.push("halted", sum(|t| t.halted));
    Ok(row)
}
