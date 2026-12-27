// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RowsMax(u64);

impl RowsMax {
	pub const fn new(rows: u64) -> Self {
		Self(rows)
	}

	pub const fn rows(self) -> u64 {
		self.0
	}
}
