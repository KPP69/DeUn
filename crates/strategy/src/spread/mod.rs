//! Mean-reversion cross-venue spread strategy (`"spread"`).
//!
//! All spread-specific models — depth walking, 1-minute bucket 24h premium
//! statistics, 11-tier trigger frequencies, 50/50 average-rank Auto pool
//! selection, tiered rejection cooldowns, and the spread execution loop —
//! are strictly encapsulated inside this module.

pub mod config;
pub mod pool;
pub mod premium;
pub mod rate_guard;
pub mod runner;
pub mod signal;
