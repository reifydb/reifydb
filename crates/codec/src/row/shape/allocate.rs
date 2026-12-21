// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{reifydb_assertions, value::datetime::DateTime};

use crate::row::{
	bytes::{EncodedRowBuilder, RowBuilder},
	catalog::EncodedCatalogRowBuilder,
	operator::{EncodedOperatorRowBuilder, write_time as write_operator_time},
	pod::EncodedPodRowBuilder,
	queue_attempt::EncodedQueueAttemptRowBuilder,
	queue_deduplication::EncodedQueueDeduplicationRowBuilder,
	shape::{RowFamily, RowShape},
};

impl RowShape {
	pub(crate) fn allocate(&self) -> EncodedRowBuilder {
		let total_size = self.get_cached_layout();
		let mut row = EncodedRowBuilder::zeroed(total_size);
		if self.family == RowFamily::Operator {
			write_operator_time(row.as_mut_slice(), DateTime::MAX);
		}
		reifydb_assertions! {
			assert!(
				row.len() == total_size,
				"allocated row length does not match the shape total_static_size, so any field accessor using pre-computed offsets will read from garbage memory (row_len={} total_size={})",
				row.len(),
				total_size
			);
		}
		row
	}

	pub fn allocate_catalog(&self) -> EncodedCatalogRowBuilder {
		assert_eq!(self.family, RowFamily::Catalog, "allocate_catalog on a shape of another family");
		EncodedCatalogRowBuilder::wrap(self.allocate())
	}

	pub fn allocate_pod(&self) -> EncodedPodRowBuilder {
		assert_eq!(self.family, RowFamily::Pod, "allocate_pod on a shape of another family");
		EncodedPodRowBuilder::wrap(self.allocate())
	}

	pub fn allocate_operator(&self) -> EncodedOperatorRowBuilder {
		assert_eq!(self.family, RowFamily::Operator, "allocate_operator on a shape of another family");
		EncodedOperatorRowBuilder::wrap(self.allocate())
	}

	pub fn allocate_queue_attempt(&self) -> EncodedQueueAttemptRowBuilder {
		assert_eq!(self.family, RowFamily::QueueAttempt, "allocate_queue_attempt on a shape of another family");
		EncodedQueueAttemptRowBuilder::wrap(self.allocate())
	}

	pub fn allocate_queue_deduplication(&self) -> EncodedQueueDeduplicationRowBuilder {
		assert_eq!(
			self.family,
			RowFamily::QueueDeduplication,
			"allocate_queue_deduplication on a shape of another family"
		);
		EncodedQueueDeduplicationRowBuilder::wrap(self.allocate())
	}
}
