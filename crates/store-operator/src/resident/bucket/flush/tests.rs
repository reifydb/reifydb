// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl BucketMap {
	pub(crate) fn flushing_count(&self) -> usize {
		self.buckets.values().map(|bucket| bucket.flushing_len()).sum()
	}
}
