//! Guards the source file paths that the design docs point readers to.
//!
//! The docs listed in `DOCS` name files such as `hotstuff/state.rs` or
//! `src/mode.rs` in backticks. This test resolves every
//! backticked `*.rs` path so that a rename cannot leave a dead pointer behind.

use std::path::{Path, PathBuf};

const DOCS: &[&str] = &[
    "docs/architecture.md",
    "docs/benchmarks.ja.md",
    "docs/bft-engine-design.ja.md",
    "docs/bft-selection.ja.md",
    "docs/bft-verification.ja.md",
    "docs/hotstuff-design.md",
    "docs/hotstuff-feature.md",
    "docs/hotstuff-patents.ja.md",
];

/// Directories (relative to the workspace root) a doc path may be relative
/// to: the workspace root itself (`mistlib-consensus-core/src/state.rs`), the
/// core crate's `src/` (`hotstuff/node.rs`), the core crate root
/// (`src/mode.rs`, `tests/cluster.rs`), the native crate root (its
/// `tests/smoke.rs`), and the bench crate root (`src/sim.rs`).
const BASES: &[&str] = &[
    "",
    "mistlib-consensus-core/src",
    "mistlib-consensus-core",
    "mistlib-consensus-native",
    "mistlib-consensus-bench",
];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("core crate lives inside the workspace")
        .to_path_buf()
}

/// Returns the contents of every inline code span that looks like a
/// relative Rust source path, e.g. `hotstuff/state.rs`.
fn rust_paths(markdown: &str) -> Vec<String> {
    markdown
        .split('`')
        .skip(1)
        .step_by(2)
        .filter(|span| span.ends_with(".rs") && span.chars().all(is_path_char))
        .map(str::to_owned)
        .collect()
}

fn is_path_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/')
}

#[test]
fn doc_source_paths_exist() {
    let root = workspace_root();
    let mut missing = Vec::new();
    let mut checked = 0;

    for doc in DOCS {
        let text = std::fs::read_to_string(root.join(doc))
            .unwrap_or_else(|err| panic!("cannot read {doc}: {err}"));
        for path in rust_paths(&text) {
            checked += 1;
            if !BASES
                .iter()
                .any(|base| root.join(base).join(&path).is_file())
            {
                missing.push(format!("{doc}: `{path}`"));
            }
        }
    }

    assert!(checked > 0, "no backticked .rs paths found in {DOCS:?}");
    assert!(
        missing.is_empty(),
        "docs name source files that do not exist (looked under {BASES:?}):\n  {}",
        missing.join("\n  ")
    );
}
