// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::{id::RowShapeId, registered::RegisteredRowShape};
use reifydb_model::interface::catalog::{row_shape::OwnedRowShape, storage::StorageId};

use super::CatalogCache;

impl CatalogCache {
	pub fn set_row_shape(&self, shape: OwnedRowShape) {
		let _guard = self.write_lock.lock();
		self.0.row_shapes.insert(shape.id(), shape);
	}

	pub fn remove_row_shape(&self, id: RowShapeId) {
		let _guard = self.write_lock.lock();
		self.0.row_shapes.remove(&id);
	}

	pub fn find_row_shape(&self, id: RowShapeId) -> Option<RegisteredRowShape> {
		self.0.row_shapes.get(&id).map(|entry| entry.value().shape.clone())
	}

	pub fn list_row_shapes(&self) -> Vec<RegisteredRowShape> {
		self.0.row_shapes.iter().map(|entry| entry.value().shape.clone()).collect()
	}

	pub fn row_shapes_by_owner(&self) -> BTreeMap<StorageId, Vec<RowShapeId>> {
		let mut owned: BTreeMap<StorageId, Vec<RowShapeId>> = BTreeMap::new();
		for entry in self.0.row_shapes.iter() {
			owned.entry(entry.value().owner).or_default().push(*entry.key());
		}
		owned
	}
}
