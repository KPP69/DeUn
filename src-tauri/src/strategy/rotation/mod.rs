//! `费率对冲轮换` (`kind = "rotation"`) strategy package.
//!
//! Ported and generalized from `Parallax-Hedge v1.12.0` (`ae_v112`/`al_v112`) for DeUn's
//! 6-venue architecture. All venue differences are driven by [`crate::venues::VenueCapabilities`].

pub mod accounting;
pub mod corridor;
pub mod exec;
pub mod maker;
pub mod params;
pub mod protect;
pub mod signal;
pub mod state_machine;
pub mod store;
pub mod timing;

pub(crate) use exec::{tick_rotation_strategy, RotationRuntimeCache};
pub use params::{MakerLegMode, RotationParams, SaveRotationStrategyInput};
pub use signal::{analyze_rotation_signals, RotationSignalReport, RotationSignalRow};
