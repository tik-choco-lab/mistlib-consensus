//! Platform-agnostic consensus implementations — Raft for trusted P2P
//! meshes ([`mode::ConsensusMode::Trusted`]) and chained HotStuff for
//! untrusted, Byzantine-prone meshes ([`mode::ConsensusMode::Untrusted`])
//! — built on top of
//! `mistlib-core`'s [`AsyncRuntime`](mistlib_core::runtime::AsyncRuntime)
//! and `L1Transport` abstractions. Compiles for native targets and for
//! `wasm32-unknown-unknown`.
//!
//! See `docs/architecture.md` for an architecture overview and
//! `docs/hotstuff-design.md` for the HotStuff protocol design.

pub mod config;
pub mod error;
pub mod hotstuff;
pub mod message;
pub mod mode;
pub mod node;
pub mod state;
pub mod storage;
pub mod transport;

pub use config::RaftConfig;
pub use error::{ConsensusError, RaftError, Result};
pub use hotstuff::{CommittedCommand, HotStuffNode};
pub use message::{LogEntry, RaftMessage};
pub use mode::{ConsensusMode, ConsensusNode};
pub use node::{RaftApplied, RaftNode};
pub use state::{Event, Output, RaftState, Role};
pub use storage::{MemoryStorage, RaftMembership, RaftSnapshot, RaftStorage};
pub use transport::{MistTransport, RaftTransport};

// Re-exported so downstream crates don't need a direct mistlib-core
// dependency just to name a `NodeId`.
pub use mistlib_core::types::NodeId;

#[cfg(all(test, not(target_family = "wasm")))]
mod readme_tests {
    fn exact_test_paths(readme: &str) -> Vec<&str> {
        readme
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("cargo test ") && line.contains("--exact"))
            .map(|line| {
                let words: Vec<_> = line.split_whitespace().collect();
                match words.as_slice() {
                    ["cargo", "test", "--offline", "--locked", "-p", "mistlib-consensus-core", "--lib", path, "--", "--exact"] => {
                        *path
                    }
                    _ => panic!("unexpected README quickstart command: {line}"),
                }
            })
            .collect()
    }

    #[test]
    fn localized_quickstarts_name_registered_tests() {
        let paths = exact_test_paths(include_str!("../../README.md"));
        assert!(!paths.is_empty(), "README.md has no exact quickstart tests");
        for (name, readme) in [
            ("README.ja.md", include_str!("../../README.ja.md")),
            ("README.zh.md", include_str!("../../README.zh.md")),
        ] {
            assert_eq!(
                paths,
                exact_test_paths(readme),
                "{name} differs from README.md"
            );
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
