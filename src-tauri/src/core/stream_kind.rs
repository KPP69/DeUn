//! Which exchange protocol a stream speaks: the venue's `StreamPlan`
//! names the protocol, and the engine's frame parser dispatches on
//! it — so the enum has to live where both sides can see it.

/// Which exchange protocol a stream speaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamKind {
    Hyperliquid,
    Lighter,
    Arcus,
    Arch,
    Popdex,
}
