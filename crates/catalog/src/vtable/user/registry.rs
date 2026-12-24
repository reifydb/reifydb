// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	vtable::{VTable, VTableId},
};
use reifydb_runtime::sync::rwlock::RwLock;

use crate::vtable::tables::{UserVTableDataFunction, VTables};

pub struct UserVTableEntry {
	pub def: Arc<VTable>,
	pub data_fn: UserVTableDataFunction,
}

impl UserVTableEntry {
	pub fn create_instance(&self) -> VTables {
		VTables::UserDefined {
			vtable: self.def.clone(),
			data_fn: self.data_fn.clone(),
			params: None,
			exhausted: false,
		}
	}
}

#[derive(Clone)]
pub struct UserVTableRegistry {
	inner: Arc<RwLock<UserVTableRegistryInner>>,
}

struct UserVTableRegistryInner {
	entries: HashMap<(NamespaceId, String), UserVTableEntry>,

	next_id: u64,
}

impl Default for UserVTableRegistry {
	fn default() -> Self {
		Self::new()
	}
}

impl UserVTableRegistry {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(RwLock::new(UserVTableRegistryInner {
				entries: HashMap::new(),
				next_id: 1000,
			})),
		}
	}

	pub fn allocate_id(&self) -> VTableId {
		let mut inner = self.inner.write();
		let id = VTableId(inner.next_id);
		inner.next_id += 1;
		id
	}

	pub fn register(&self, namespace: NamespaceId, name: String, entry: UserVTableEntry) {
		let mut inner = self.inner.write();
		inner.entries.insert((namespace, name), entry);
	}

	pub fn find_by_name(&self, namespace: NamespaceId, name: &str) -> Option<VTables> {
		let inner = self.inner.read();
		inner.entries.get(&(namespace, name.to_string())).map(|e| e.create_instance())
	}

	pub fn list_definitions(&self) -> Vec<Arc<VTable>> {
		let inner = self.inner.read();
		inner.entries.values().map(|e| e.def.clone()).collect()
	}

	pub fn clear(&self) {
		let mut inner = self.inner.write();
		inner.entries.clear();
	}
}
