//! Core domain models, state machines, retry backoff, and schedule calculations for Schedar.

pub mod constants;
pub mod error;
pub mod models;
pub mod retry;
pub mod schedule;
pub mod state;

pub use constants::*;
pub use error::CoreError;
pub use models::*;
pub use retry::{compute_retry_backoff_ms, compute_retry_ready_at};
pub use schedule::{
    compute_initial_next_fire_at, next_fire_time, parse_timezone, plan_schedule_fire,
    validate_cron_expr, MisfirePlan,
};
pub use uuid::Uuid;

/// Generates a time-ordered UUIDv7 primary key.
pub fn new_id() -> Uuid {
    Uuid::now_v7()
}
