// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExportBatchSize(usize);

impl ExportBatchSize {
	pub const fn new(spans: usize) -> Self {
		Self(spans)
	}

	pub const fn spans(self) -> usize {
		self.0
	}
}
