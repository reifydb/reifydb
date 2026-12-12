// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		binding::{Binding, BindingProtocol},
		id::{connector::BindingId, object::NamespaceId, routine::ProcedureId},
	},
};

use super::{CatalogCache, MultiVersionBinding};

#[derive(Debug, Clone)]
pub(crate) struct ProcedureBindings {
	ids: Vec<BindingId>,
	removed_at: CommitVersion,
}

impl CatalogCache {
	pub fn find_binding_at(&self, id: BindingId, version: CommitVersion) -> Option<Binding> {
		self.bindings.get(&id).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_binding(&self, id: BindingId) -> Option<Binding> {
		self.bindings.get(&id).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_binding_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Binding> {
		self.bindings_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let id = *entry.value();
			self.find_binding_at(id, version)
		})
	}

	pub fn find_binding_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Binding> {
		self.bindings_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let id = *entry.value();
			self.find_binding(id)
		})
	}

	pub fn list_bindings_for_procedure_at(
		&self,
		procedure_id: ProcedureId,
		version: CommitVersion,
	) -> Option<Vec<Binding>> {
		let Some(entry) = self.bindings_by_procedure.get(&procedure_id) else {
			return Some(Vec::new());
		};
		let bindings = entry.value();
		if version < bindings.removed_at {
			return None;
		}
		Some(bindings.ids.iter().filter_map(|id| self.find_binding_at(*id, version)).collect())
	}

	pub fn find_grpc_binding_by_name(&self, name: &str) -> Option<Binding> {
		self.bindings_by_grpc_name.get(name).and_then(|entry| self.find_binding(*entry.value()))
	}

	pub fn find_ws_binding_by_name(&self, name: &str) -> Option<Binding> {
		self.bindings_by_ws_name.get(name).and_then(|entry| self.find_binding(*entry.value()))
	}

	pub fn list_http_bindings(&self) -> Vec<Binding> {
		self.bindings_http.iter().filter_map(|entry| self.find_binding(*entry.key())).collect()
	}

	pub fn set_binding(&self, id: BindingId, version: CommitVersion, binding: Option<Binding>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.bindings.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			if let Some(ids_entry) = self.bindings_by_procedure.get(&pre.procedure_id) {
				let mut bindings = ids_entry.value().clone();
				bindings.ids.retain(|existing| *existing != id);
				bindings.removed_at = bindings.removed_at.max(version);
				drop(ids_entry);
				self.bindings_by_procedure.insert(pre.procedure_id, bindings);
			}
			self.bindings_by_name.remove(&(pre.namespace, pre.name.clone()));
			match &pre.protocol {
				BindingProtocol::Grpc {
					name,
				} => {
					self.bindings_by_grpc_name.remove(name);
				}
				BindingProtocol::Ws {
					name,
				} => {
					self.bindings_by_ws_name.remove(name);
				}
				BindingProtocol::Http {
					..
				} => {
					self.bindings_http.remove(&id);
				}
			}
		}

		let multi = self.bindings.get_or_insert_with(id, MultiVersionBinding::new);
		if let Some(new) = binding {
			if let Some(entry) = self.bindings_by_procedure.get(&new.procedure_id) {
				let mut bindings = entry.value().clone();
				if !bindings.ids.contains(&id) {
					bindings.ids.push(id);
				}
				drop(entry);
				self.bindings_by_procedure.insert(new.procedure_id, bindings);
			} else {
				self.bindings_by_procedure.insert(
					new.procedure_id,
					ProcedureBindings {
						ids: vec![id],
						removed_at: CommitVersion(0),
					},
				);
			}

			self.bindings_by_name.insert((new.namespace, new.name.clone()), id);
			match &new.protocol {
				BindingProtocol::Grpc {
					name,
				} => {
					self.bindings_by_grpc_name.insert(name.clone(), id);
				}
				BindingProtocol::Ws {
					name,
				} => {
					self.bindings_by_ws_name.insert(name.clone(), id);
				}
				BindingProtocol::Http {
					..
				} => {
					self.bindings_http.insert(id, ());
				}
			}

			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}
