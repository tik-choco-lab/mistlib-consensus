use mistlib_consensus_core::hotstuff::{
    HotStuffState, MemoryBlockStore, NoopCrypto, PacemakerConfig,
};
use mistlib_consensus_core::NodeId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone, Default)]
struct WarningCounter(Arc<AtomicUsize>);

impl tracing::Subscriber for WarningCounter {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn event(&self, event: &tracing::Event<'_>) {
        if self.enabled(event.metadata()) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        unreachable!("node construction only emits events")
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn construction_warns_below_four_distinct_validators() {
    let warnings = WarningCounter::default();
    // Keep both cases under one subscriber in a separate test binary so
    // parallel HotStuff construction cannot interfere with callsite registration.
    tracing::subscriber::with_default(warnings.clone(), || {
        let construct = |validators: &[&str]| {
            HotStuffState::new(
                NodeId("a".into()),
                validators.iter().map(|id| NodeId((*id).into())).collect(),
                MemoryBlockStore::new(),
                NoopCrypto,
                PacemakerConfig::default(),
            )
        };

        let supported = construct(&["b", "c", "d"]);
        assert_eq!(supported.validators().count(), 4);
        assert_eq!(warnings.0.load(Ordering::Relaxed), 0);

        let undersized = construct(&["a", "b", "b", "c"]);
        assert_eq!(undersized.validators().count(), 3);
        assert_eq!(warnings.0.load(Ordering::Relaxed), 1);
    });
}
