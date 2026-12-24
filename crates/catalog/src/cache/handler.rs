// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::util::multi::MultiVersionContainer;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		handler::Handler,
		id::{object::NamespaceId, routine::HandlerId},
	},
};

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
			let handler_id = entry.value().get(version)?;
			self.find_handler_at(handler_id, version)
		})
	}

	pub fn set_handler(&self, id: HandlerId, version: CommitVersion, handler: Option<Handler>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.handlers.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			if let Some(name_entry) = self.handlers_by_name.get(&(pre.namespace, pre.name.clone())) {
				name_entry.value().remove(version);
			}
		}

		let multi = self.handlers.get_or_insert_with(id, MultiVersionHandler::new);
		if let Some(new) = handler {
			self.handlers_by_name
				.get_or_insert_with((new.namespace, new.name.clone()), MultiVersionContainer::new)
				.value()
				.insert(version, id);

			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}
