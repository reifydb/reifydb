// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::user::{UserVTable, UserVTableColumn};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_value::error::ValueError;

use crate::framework::surface_layout;

#[derive(Clone)]
pub struct CurrentCache {
	columns: Vec<UserVTableColumn>,
	data: Arc<RwLock<(RowLayout, Vec<Row>)>>,
}

impl CurrentCache {
	pub fn new(columns: Vec<UserVTableColumn>) -> Result<Self, ValueError> {
		let layout = surface_layout(&columns)?;
		Ok(Self {
			columns,
			data: Arc::new(RwLock::new((layout, Vec::new()))),
		})
	}

	pub fn store(&self, layout: RowLayout, rows: Vec<Row>) {
		*self.data.write() = (layout, rows);
	}

	pub fn load(&self) -> (RowLayout, Vec<Row>) {
		self.data.read().clone()
	}

	pub fn columns(&self) -> Vec<UserVTableColumn> {
		self.columns.clone()
	}
}

#[derive(Clone)]
pub struct CurrentVTable {
	cache: CurrentCache,
}

impl CurrentVTable {
	pub fn new(cache: CurrentCache) -> Self {
		Self {
			cache,
		}
	}
}

impl UserVTable for CurrentVTable {
	fn vtable(&self) -> Vec<UserVTableColumn> {
		self.cache.columns()
	}

	fn get(&self) -> (RowLayout, Vec<Row>) {
		self.cache.load()
	}
}
