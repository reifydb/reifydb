// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		handler::Handler,
		id::{object::NamespaceId, routine::HandlerId},
	},
};
use reifydb_value::value::sumtype::VariantRef;

use crate::cache::{CatalogCache, MultiVersionHandler};

impl CatalogCache {
	pub fn find_handler_at(&self, handler: HandlerId, version: CommitVersion) -> Option<Handler> {
		self.handlers.get(&handler).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_handler_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Handler> {
		self.handlers_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let handler_id = *entry.value();
			self.find_handler_at(handler_id, version)
		})
	}

	pub fn list_handlers_for_variant_at(&self, variant: VariantRef, version: CommitVersion) -> Vec<Handler> {
		if let Some(entry) = self.handlers_by_variant.get(&variant) {
			entry.value().iter().filter_map(|id| self.find_handler_at(*id, version)).collect()
		} else {
			vec![]
		}
	}

	pub fn set_handler(&self, id: HandlerId, version: CommitVersion, handler: Option<Handler>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.handlers.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.handlers_by_name.remove(&(pre.namespace, pre.name.clone()));

			if let Some(ids_entry) = self.handlers_by_variant.get(&pre.variant) {
				let mut ids = ids_entry.value().clone();
				ids.retain(|existing| *existing != id);
				drop(ids_entry);
				self.handlers_by_variant.insert(pre.variant, ids);
			}
		}

		let multi = self.handlers.get_or_insert_with(id, MultiVersionHandler::new);
		if let Some(new) = handler {
			self.handlers_by_name.insert((new.namespace, new.name.clone()), id);

			if let Some(entry) = self.handlers_by_variant.get(&new.variant) {
				let mut ids = entry.value().clone();
				if !ids.contains(&id) {
					ids.push(id);
				}
				drop(entry);
				self.handlers_by_variant.insert(new.variant, ids);
			} else {
				self.handlers_by_variant.insert(new.variant, vec![id]);
			}

			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
mod tests;
