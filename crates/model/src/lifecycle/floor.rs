// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, duration::Duration};

use crate::common::CommitVersion;

pub trait FlushFloor: Send + Sync + 'static {
	fn floor(&self) -> CommitVersion;
}

pub trait QueryFloor: Send + Sync + 'static {
	fn effective_gc_cutoff(&self) -> CommitVersion;
}

pub trait ConsumerPositions: Send + Sync + 'static {
	fn position_min(&self) -> Option<CommitVersion>;
}

pub fn row_expiry_floor(clock: DateTime, ttl: Duration) -> Option<DateTime> {
	clock.checked_sub(ttl)?.checked_add(Duration::from_nanoseconds_const(1))
}
