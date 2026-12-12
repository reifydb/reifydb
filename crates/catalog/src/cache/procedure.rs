// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{object::NamespaceId, routine::ProcedureId},
		procedure::Procedure,
	},
	util::multi::MultiVersionContainer,
};
use reifydb_value::value::sumtype::VariantRef;

use crate::cache::{CatalogCache, MultiVersionProcedure};

impl CatalogCache {
	pub fn find_procedure_at(&self, procedure: ProcedureId, version: CommitVersion) -> Option<Procedure> {
		self.procedures.get(&procedure).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_procedure_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Procedure> {
		self.procedures_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let procedure_id = entry.value().get(version)?;
			self.find_procedure_at(procedure_id, version)
		})
	}

	pub fn find_procedure(&self, procedure: ProcedureId) -> Option<Procedure> {
		self.procedures.get(&procedure).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_procedure_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Procedure> {
		self.procedures_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let procedure_id = entry.value().get_latest()?;
			self.find_procedure(procedure_id)
		})
	}

	pub fn list_procedures_for_variant_at(&self, variant: VariantRef, version: CommitVersion) -> Vec<Procedure> {
		if let Some(entry) = self.procedures_by_variant.get(&variant) {
			let ids = entry.value().get(version).unwrap_or_default();
			ids.into_iter().filter_map(|id| self.find_procedure_at(id, version)).collect()
		} else {
			vec![]
		}
	}

	pub fn set_procedure(&self, id: ProcedureId, version: CommitVersion, procedure: Option<Procedure>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.procedures.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			if let Some(name_entry) =
				self.procedures_by_name.get(&(pre.namespace(), pre.name().to_string()))
			{
				name_entry.value().remove(version);
			}

			if let Some(variant) = pre.event_variant()
				&& let Some(ids_entry) = self.procedures_by_variant.get(&variant)
			{
				let mut ids = ids_entry.value().get_latest().unwrap_or_default();
				ids.retain(|existing| *existing != id);
				ids_entry.value().insert(version, ids);
			}
		}

		let multi = self.procedures.get_or_insert_with(id, MultiVersionProcedure::new);
		if let Some(new) = procedure {
			self.procedures_by_name
				.get_or_insert_with(
					(new.namespace(), new.name().to_string()),
					MultiVersionContainer::new,
				)
				.value()
				.insert(version, id);

			if let Some(variant) = new.event_variant() {
				let entry = self
					.procedures_by_variant
					.get_or_insert_with(variant, MultiVersionContainer::new);
				let mut ids = entry.value().get_latest().unwrap_or_default();
				if !ids.contains(&id) {
					ids.push(id);
				}
				entry.value().insert(version, ids);
			}

			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}
