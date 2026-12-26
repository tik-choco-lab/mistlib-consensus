//! `cargo run --release -p mistlib-consensus-bench --features hotstuff -- help`

use mistlib_consensus_bench::alloc::CountingAlloc;
use mistlib_consensus_bench::client::Load;
use mistlib_consensus_bench::engine::{Kind, Setup};
use mistlib_consensus_bench::{live, sim, stats::Row};
use std::collections::HashMap;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

const HELP: &str = "\
usage: mistlib-consensus-bench <sim|live|recover|calibrate> [--name value]... [--spread] [--header]

common  --engine raft|hotstuff|bft|bft-proto  --n 4  --voters N  --window 256 | --rate 100
        --batch 64  --payload 128  --warmup-ms  --duration-ms  --timeout-ms
sim     --seed 1  --delay-ms 25  --jitter-ms 10  --uplink-mbps 100 (0: unlimited)
        --retry-ms  --faulty K  --fault-ms 5000  --heal-ms 10000  --slow-ms 300
        --verify-us 25  --persist-us 0  --memo (faster, no CPU columns)
        --fault none|crash-leader|crash|isolate|partition|restart|restart-all
                |equivocate|fork|bad-signature|slow|forge
live    --store EMPTY_DIR (bft only; synced files instead of memory)
recover --heights 1000  --n 4  --store EMPTY_DIR
Prints one CSV line. --header prints the column names first.
--voters leaves the other nodes as learners (raft, bft). For bft --batch only
limits how many commands a node takes at once, not the size of a block.
hotstuff and bft-proto need the `hotstuff` Cargo feature, bft needs `bft`, and
raft with more than 64 learners needs `raft-eval-learners`.";

struct Args(HashMap<String, String>);

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut map = HashMap::new();
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            let name = arg
                .strip_prefix("--")
                .ok_or_else(|| format!("unexpected argument {arg}"))?;
            let value = args
                .next_if(|next| !next.starts_with("--"))
                .unwrap_or_default();
            map.insert(name.to_owned(), value);
        }
        Ok(Self(map))
    }

    fn take<T: std::str::FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        self.0
            .remove(name)
            .map(|v| v.parse().map_err(|_| format!("bad value for --{name}")))
            .transpose()
    }

    fn set<T: std::str::FromStr>(&mut self, name: &str, target: &mut T) -> Result<(), String> {
        if let Some(value) = self.take(name)? {
            *target = value;
        }
        Ok(())
    }
}

fn run() -> Result<(), String> {
    let mut argv = std::env::args().skip(1);
    let mode = argv.next().unwrap_or_else(|| "help".into());
    let given: Vec<_> = argv.filter(|a| a != "--header").collect();
    let header = std::env::args().any(|a| a == "--header");
    let mut args = Args::parse(given.iter().cloned())?;
    if mode == "calibrate" {
        return calibrate();
    }
    if mode == "recover" {
        return recover(args);
    }
    if mode != "sim" && mode != "live" {
        println!("{HELP}");
        return Ok(());
    }
    let engine: String = args.take("engine")?.unwrap_or_else(|| "raft".into());
    let kind = Kind::parse(&engine).ok_or("unknown engine (or built without its feature)")?;
    let mut c = sim::Config::new(kind, args.take("n")?.unwrap_or(4));
    args.set("voters", &mut c.voters)?;
    c.faulty = kind.max_faults(c.voters);
    if let Some(window) = args.take("window")? {
        c.load = Load::Closed(window);
    }
    if let Some(rate) = args.take("rate")? {
        c.load = Load::Open(rate);
        c.retry_ms = 1_000;
    }
    args.set("batch", &mut c.batch)?;
    args.set("payload", &mut c.payload)?;
    args.set("warmup-ms", &mut c.warmup_ms)?;
    args.set("duration-ms", &mut c.duration_ms)?;
    c.timeout_ms = args.take("timeout-ms")?;
    if mode == "sim" {
        args.set("seed", &mut c.seed)?;
        args.set("delay-ms", &mut c.delay_ms)?;
        args.set("jitter-ms", &mut c.jitter_ms)?;
        args.set("uplink-mbps", &mut c.uplink_mbps)?;
        args.set("retry-ms", &mut c.retry_ms)?;
        args.set("faulty", &mut c.faulty)?;
        args.set("fault-ms", &mut c.fault_ms)?;
        args.set("heal-ms", &mut c.heal_ms)?;
        args.set("slow-ms", &mut c.slow_ms)?;
        for (name, ns) in [
            ("verify-us", &mut c.costs.verify_ns),
            ("persist-us", &mut c.costs.persist_ns),
        ] {
            if let Some(us) = args.take::<u64>(name)? {
                *ns = us * 1000;
            }
        }
        c.memo = args.0.remove("memo").is_some();
        c.spread = args.0.remove("spread").is_some();
        if let Some(name) = args.0.remove("fault") {
            c.fault = sim::Fault::parse(&name).ok_or("unknown fault")?;
        }
    }
    let store = match mode.as_str() {
        "live" => args.take("store")?,
        _ => None,
    };
    if let Some(name) = args.0.keys().next() {
        return Err(format!("unknown option --{name}"));
    }
    let mut row: Row = if mode == "sim" {
        sim::run(&c)?
    } else {
        live::run(&live::Config {
            setup: Setup {
                kind,
                n: c.n,
                voters: c.voters,
                seed: 1,
                timeout_ms: c.timeout_ms,
                store,
            },
            load: c.load,
            batch: c.batch,
            payload: c.payload,
            warmup_ms: c.warmup_ms,
            duration_ms: c.duration_ms,
        })?
    };
    // Enough to repeat the run.
    row.push("args", given.join(" "));
    if header {
        println!("{}", row.header());
    }
    println!("{}", row.line());
    Ok(())
}

#[cfg(feature = "hotstuff")]
fn calibrate() -> Result<(), String> {
    use mistlib_consensus_bench::crypto::{registry, CountingCrypto};
    use mistlib_consensus_bench::{engine::node_id, stats::thread_cpu_ns};
    use mistlib_consensus_core::hotstuff::crypto::CryptoProvider;

    const ROUNDS: u64 = 20_000;
    let id = node_id(0);
    let crypto = CountingCrypto::new(0, registry(std::slice::from_ref(&id)), false);
    let digest = [7; 32];
    let start = thread_cpu_ns();
    let mut signature = Vec::new();
    for _ in 0..ROUNDS {
        signature = crypto.sign(std::hint::black_box(&digest));
    }
    let signed = thread_cpu_ns();
    for _ in 0..ROUNDS {
        assert!(crypto.verify(&id, std::hint::black_box(&digest), &signature));
    }
    let verified = thread_cpu_ns();
    println!("sign_ns={}", (signed - start) / ROUNDS);
    println!("verify_ns={}", (verified - signed) / ROUNDS);
    #[cfg(feature = "bft")]
    {
        use mistlib_consensus_core::bft::{ClusterId, ValidatorKey, Vote, VoteKind};
        let (cluster, key) = (
            ClusterId([1; 32]),
            ValidatorKey::insecure_from_seed([7; 32]),
        );
        let cast = || Vote::sign_unchecked(&cluster, &key, VoteKind::Prevote, (0, 1, 0), None);
        let vote = cast();
        let start = thread_cpu_ns();
        for _ in 0..ROUNDS {
            std::hint::black_box(cast());
        }
        let signed = thread_cpu_ns();
        for _ in 0..ROUNDS {
            assert!(std::hint::black_box(&vote).verify(&cluster));
        }
        let verified = thread_cpu_ns();
        println!("bft_cast_vote_ns={}", (signed - start) / ROUNDS);
        println!("bft_verify_vote_ns={}", (verified - signed) / ROUNDS);
    }
    Ok(())
}

#[cfg(feature = "bft")]
fn recover(mut args: Args) -> Result<(), String> {
    let heights = args.take("heights")?.unwrap_or(1000);
    let n = args.take("n")?.unwrap_or(4);
    let dir = args.take("store")?.ok_or("--store EMPTY_DIR is missing")?;
    let (seconds, bytes) = mistlib_consensus_bench::bft_engine::measure_recovery(heights, n, dir)?;
    println!("{heights},{n},{:.1},{bytes}", seconds * 1000.0);
    Ok(())
}

#[cfg(not(feature = "bft"))]
fn recover(_: Args) -> Result<(), String> {
    Err("recover needs the `bft` feature".into())
}

#[cfg(not(feature = "hotstuff"))]
fn calibrate() -> Result<(), String> {
    Err("calibrate needs the `hotstuff` feature".into())
}

fn main() {
    if let Err(message) = run() {
        eprintln!("error: {message}");
        std::process::exit(2);
    }
}
