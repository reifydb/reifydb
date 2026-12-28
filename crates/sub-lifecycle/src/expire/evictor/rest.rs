// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::storage::StorageId, row::Ttl};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

use crate::expire::evictor::EvictorState;

const REST_TTL_DIVISOR: i64 = 10;
const REST_MIN: Duration = Duration::from_seconds_const(5);
const REST_MAX: Duration = Duration::from_hours_const(1);

pub(crate) struct Rest {
	ttl: Ttl,
	until: DateTime,
}

impl EvictorState {
	pub(crate) fn is_resting(&self, storage: StorageId, ttl: &Ttl, now: DateTime) -> bool {
		self.rests.get(&storage).is_some_and(|rest| rest.ttl == *ttl && now < rest.until)
	}

	pub(crate) fn rest(&mut self, storage: StorageId, ttl: &Ttl, now: DateTime) {
		self.rests.insert(
			storage,
			Rest {
				ttl: ttl.clone(),
				until: now.saturating_add(rest_for(ttl)),
			},
		);
	}
}

pub(crate) fn rest_for(ttl: &Ttl) -> Duration {
	let Ok(nanos) = ttl.duration.nanoseconds() else {
		return REST_MAX;
	};
	let rest = (nanos / REST_TTL_DIVISOR).clamp(REST_MIN.get_nanos(), REST_MAX.get_nanos());
	Duration::from_nanoseconds_const(rest)
}
