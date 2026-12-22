mod scheduler;
pub use scheduler::*;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub type CountRandom = std::sync::Arc<dyn Fn() -> f64 + Send + Sync>;

mod cache;
mod service;
pub use cache::{CountCache, CountCacheRecord};
pub use service::*;
