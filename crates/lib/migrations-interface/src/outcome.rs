//! What a run of the migrations did.

use std::num::NonZeroUsize;

/// What a run of the migrations did.
#[derive(Debug)]
pub enum Outcome {
    /// Every one of the migrations was applied already.
    NothingPending,

    /// The run applied the pending migrations.
    Applied {
        /// How many migrations the run applied.
        migrations: NonZeroUsize,
    },
}
