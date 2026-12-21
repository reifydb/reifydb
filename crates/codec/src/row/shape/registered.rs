// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use crate::row::{
	bytes::{EncodedRowBuilder, RowBuilder, write_shape_id},
	queue::EncodedQueueRowBuilder,
	ringbuffer::EncodedRingBufferRowBuilder,
	series::EncodedSeriesRowBuilder,
	shape::{RowFamily, RowShape, id::RowShapeId},
	table::EncodedTableRowBuilder,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredRowShape {
	shape: RowShape,
	id: RowShapeId,
}

impl RegisteredRowShape {
	pub fn new(shape: RowShape, id: RowShapeId) -> Self {
		assert!(
			matches!(
				shape.family(),
				RowFamily::Table | RowFamily::Series | RowFamily::RingBuffer | RowFamily::Queue
			),
			"a {:?} shape carries no shape id, so it is never registered",
			shape.family()
		);
		assert!(
			id <= RowShapeId::MAX,
			"shape id {id} is above {}, so it would spill into the flag bits",
			RowShapeId::MAX
		);
		Self {
			shape,
			id,
		}
	}

	pub fn id(&self) -> RowShapeId {
		self.id
	}

	pub fn shape(&self) -> &RowShape {
		&self.shape
	}

	pub fn into_shape(self) -> RowShape {
		self.shape
	}

	pub fn allocate_table(&self) -> EncodedTableRowBuilder {
		EncodedTableRowBuilder::wrap(self.stamped(RowFamily::Table, "allocate_table"))
	}

	pub fn allocate_series(&self) -> EncodedSeriesRowBuilder {
		EncodedSeriesRowBuilder::wrap(self.stamped(RowFamily::Series, "allocate_series"))
	}

	pub fn allocate_ringbuffer(&self) -> EncodedRingBufferRowBuilder {
		EncodedRingBufferRowBuilder::wrap(self.stamped(RowFamily::RingBuffer, "allocate_ringbuffer"))
	}

	pub fn allocate_queue(&self) -> EncodedQueueRowBuilder {
		EncodedQueueRowBuilder::wrap(self.stamped(RowFamily::Queue, "allocate_queue"))
	}

	pub fn allocate(&self) -> EncodedRowBuilder {
		let mut row = self.shape.allocate();
		write_shape_id(row.as_mut_slice(), self.id);
		row
	}

	fn stamped(&self, family: RowFamily, allocator: &str) -> EncodedRowBuilder {
		assert_eq!(self.shape.family(), family, "{allocator} on a shape of another family");
		self.allocate()
	}
}

impl Deref for RegisteredRowShape {
	type Target = RowShape;

	fn deref(&self) -> &Self::Target {
		&self.shape
	}
}
