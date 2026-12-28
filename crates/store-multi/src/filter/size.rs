// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Debug, Formatter};

use reifydb_filter::{size::FilterSize, size_keys::SizeKeys};
use reifydb_model::default::store::multi_filter_keys_min;

use crate::tier::persistent::sqlite::storage::SqlitePersistentStorage;

const HEADROOM: u64 = 2;

pub struct EstimatedRows {
	storage: SqlitePersistentStorage,
}

impl EstimatedRows {
	pub fn new(storage: SqlitePersistentStorage) -> Self {
		Self {
			storage,
		}
	}

	fn rows(&self) -> u64 {
		self.storage.estimated_table_sizes().iter().map(|size| size.rows.as_u64()).sum()
	}
}

impl Debug for EstimatedRows {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.debug_struct("EstimatedRows").field("rows", &self.rows()).finish()
	}
}

impl FilterSize for EstimatedRows {
	fn size_keys(&self) -> SizeKeys {
		SizeKeys::new((self.rows() * HEADROOM).max(multi_filter_keys_min()))
	}

	fn live_keys(&self) -> Option<u64> {
		Some(self.rows())
	}
}
