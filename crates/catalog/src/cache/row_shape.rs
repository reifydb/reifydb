// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{id::RowShapeId, registered::RegisteredRowShape};

use super::CatalogCache;

impl CatalogCache {
	pub fn set_row_shape(&self, shape: RegisteredRowShape) {
		let _guard = self.write_lock.lock();
		self.0.row_shapes.insert(shape.id(), shape);
	}

	pub fn find_row_shape(&self, id: RowShapeId) -> Option<RegisteredRowShape> {
		self.0.row_shapes.get(&id).map(|entry| entry.value().clone())
	}

	pub fn list_row_shapes(&self) -> Vec<RegisteredRowShape> {
		self.0.row_shapes.iter().map(|entry| entry.value().clone()).collect()
	}
}
