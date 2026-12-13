// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Debug, Formatter};

use reifydb_filter::{size::FilterSize, size_keys::SizeKeys};

use crate::{persistent::PersistentTier, resident::FILTER_KEYS_MIN};

const HEADROOM: u64 = 2;

pub(crate) struct EstimatedState {
	persistent: PersistentTier,
}

impl EstimatedState {
	pub(crate) fn new(persistent: PersistentTier) -> Self {
		Self {
			persistent,
		}
	}
}

impl Debug for EstimatedState {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.debug_struct("EstimatedState").field("rows", &self.persistent.estimated_rows()).finish()
	}
}

impl FilterSize for EstimatedState {
	fn size_keys(&self) -> SizeKeys {
		let rows = self.persistent.estimated_rows().unwrap_or(0);
		SizeKeys::new((rows * HEADROOM).max(FILTER_KEYS_MIN))
	}

	fn live_keys(&self) -> Option<u64> {
		self.persistent.estimated_rows()
	}
}
