//! PoolMethod and the `plan_apply` dispatcher.

use chrono::{DateTime, Utc};

use crate::error::LedgerError;
use crate::plan::{PlanResult, TrxLineRequest};
use crate::snapshot::Snapshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PoolMethod {
    Fifo,
    Lifo,
    Wac,
    Std,
    Specific,
}

impl PoolMethod {
    /// The SQL `pool_method` text.
    pub fn as_sql(self) -> &'static str {
        match self {
            PoolMethod::Fifo => "fifo",
            PoolMethod::Lifo => "lifo",
            PoolMethod::Wac => "wac",
            PoolMethod::Std => "std",
            PoolMethod::Specific => "specific",
        }
    }

    /// The inverse of [`as_sql`](Self::as_sql). None for any other text.
    pub fn from_sql(text: &str) -> Option<Self> {
        Some(match text {
            "fifo" => PoolMethod::Fifo,
            "lifo" => PoolMethod::Lifo,
            "wac" => PoolMethod::Wac,
            "std" => PoolMethod::Std,
            "specific" => PoolMethod::Specific,
            _ => return None,
        })
    }
}

/// Plan the lines of STD and specific pools (design-v3.2 §3). A FIFO, LIFO or WAC
/// pool here is a dispatch bug and fails: one SQL statement posts its line, and the
/// recalc engine assigns its final cost (§5).
///
/// `snapshot` is mutated in place so later lines see earlier lines' effects.
pub fn plan_apply(
    snapshot: &mut Snapshot,
    lines: &[TrxLineRequest],
    posted_at: DateTime<Utc>,
) -> Result<PlanResult, LedgerError> {
    let mut result = PlanResult::default();
    for line in lines {
        let method = snapshot
            .method_of
            .get(&line.pool_id)
            .copied()
            .ok_or(LedgerError::UnknownPool(line.pool_id))?;
        match method {
            PoolMethod::Std => {
                crate::standard::apply_std(snapshot, line, &mut result, posted_at)?
            }
            PoolMethod::Specific => {
                crate::specific::apply_specific(snapshot, line, &mut result, posted_at)?
            }
            PoolMethod::Fifo | PoolMethod::Lifo | PoolMethod::Wac => {
                return Err(LedgerError::MethodMismatch { pool_id: line.pool_id, method })
            }
        }
    }
    Ok(result)
}
