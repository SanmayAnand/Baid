//! Single-flight demand loads and cancellable speculative work.

mod prefetch;
mod singleflight;

pub use prefetch::{Prefetch, TaskState};
pub use singleflight::{Role, SingleFlight};
