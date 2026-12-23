//! Platform-agnostic Raft consensus for trusted P2P meshes
//! ([`mode::ConsensusMode::Trusted`]), built on top of `mistlib-core`'s [`AsyncRuntime`](mistlib_core::runtime::AsyncRuntime)
//! and `L1Transport` abstractions. Compiles for native targets and for
//! `wasm32-unknown-unknown`.
//!
//! The `hotstuff` Cargo feature, off by default, adds a chained HotStuff
//! engine (`hotstuff` module, `ConsensusMode::Untrusted`) kept for
//! comparison and evaluation.
//!
//! The `bft` feature, also off by default, adds the Byzantine fault tolerant
//! engine meant to replace it (`bft` module).
//!
//! See `docs/architecture.md` for an architecture overview,
//! `docs/hotstuff-feature.md` for what the feature gates, and
//! `docs/hotstuff-design.md` for the HotStuff protocol design.

#[cfg(feature = "bft")]
pub mod bft;
pub mod config;
pub mod error;
#[cfg(feature = "hotstuff")]
pub mod hotstuff;
pub mod message;
pub mod mode;
pub mod node;
pub mod state;
pub mod storage;
pub mod transport;

pub use config::RaftConfig;
pub use error::{ConsensusError, RaftError, Result};
#[cfg(feature = "hotstuff")]
pub use hotstuff::HotStuffNode;
pub use message::{LogEntry, RaftMessage};
pub use mode::{CommittedCommand, ConsensusMode, ConsensusNode};
pub use node::{RaftApplied, RaftNode};
pub use state::{Event, Output, RaftState, Role};
pub use storage::{MemoryStorage, RaftMembership, RaftSnapshot, RaftStorage};
pub use transport::{MistTransport, RaftTransport};

// Re-exported so downstream crates don't need a direct mistlib-core
// dependency just to name a `NodeId`.
pub use mistlib_core::types::NodeId;

#[cfg(all(test, not(target_family = "wasm")))]
mod readme_tests {
    const READMES: [(&str, &str); 3] = [
        ("README.md", include_str!("../../README.md")),
        ("README.ja.md", include_str!("../../README.ja.md")),
        ("README.zh.md", include_str!("../../README.zh.md")),
    ];

    fn commands<'a>(readme: &'a str, prefix: &'a str) -> impl Iterator<Item = &'a str> {
        readme
            .split('`')
            .flat_map(str::lines)
            .map(str::trim)
            .filter(move |line| line.starts_with(prefix))
    }

    #[test]
    fn localized_quickstarts_name_existing_examples() {
        let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");
        let mut missing = Vec::new();
        for (name, readme) in READMES {
            for command in commands(readme, "cargo run ") {
                let mut args = command.split_whitespace().take_while(|arg| *arg != "--");
                if args.any(|arg| arg == "--example") {
                    let example = args.next().expect("missing README example name");
                    if !examples.join(format!("{example}.rs")).is_file()
                        && !examples.join(example).join("main.rs").is_file()
                    {
                        missing.push(format!("{name}: {example}"));
                    }
                }
            }
        }
        assert!(
            missing.is_empty(),
            "README quickstarts name missing examples:\n{}",
            missing.join("\n")
        );
    }

    #[test]
    fn localized_quickstarts_show_raft_first_commit_output() {
        let expected = "node 1 applied #1 hello\nnode 2 applied #1 hello\nnode 3 applied #1 hello";
        for (name, readme) in READMES {
            let after_command = readme
                .split_once("--example raft_first_commit`")
                .unwrap_or_else(|| panic!("{name} has no raft_first_commit quickstart"))
                .1;
            let block = after_command
                .split_once("```text\n")
                .and_then(|(_, rest)| rest.split_once("\n```"))
                .unwrap_or_else(|| panic!("{name} has no raft_first_commit output block"))
                .0;
            assert_eq!(
                block, expected,
                "{name} shows a different raft_first_commit output"
            );
        }
    }

    fn test_paths(readme: &str) -> Vec<&str> {
        commands(readme, "cargo test ")
            .filter(|line| !line.starts_with("cargo test --workspace"))
            .map(|line| {
                let words: Vec<_> = line.split_whitespace().collect();
                match words.as_slice() {
                    ["cargo", "test", "--offline", "--locked", "-p", "mistlib-consensus-core", "--lib", path, "--", "--exact"]
                    | ["cargo", "test", "--offline", "--locked", "-p", "mistlib-consensus-core", "--lib", path] => {
                        *path
                    }
                    _ => panic!("unexpected README quickstart command: {line}"),
                }
            })
            .collect()
    }

    #[test]
    fn localized_quickstarts_name_registered_tests() {
        let [(_, english), translations @ ..] = READMES;
        let paths = test_paths(english);
        assert!(!paths.is_empty(), "README.md has no named quickstart tests");
        for (name, readme) in translations {
            assert_eq!(paths, test_paths(readme), "{name} differs from README.md");
        }

        // List tests from this harness so module moves and renames are both detected.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--list", "--format", "terse"])
            .output()
            .expect("could not list unit tests");
        assert!(
            output.status.success(),
            "could not list unit tests: {output:?}"
        );
        let listing = String::from_utf8(output.stdout).unwrap();
        for path in paths {
            assert!(
                listing
                    .lines()
                    .any(|line| line.strip_suffix(": test") == Some(path)),
                "README quickstart names an unregistered test: {path}"
            );
        }
    }
}
