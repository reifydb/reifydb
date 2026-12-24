// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod authentication;
pub mod authentication_method;
pub mod binding;
pub mod column;
pub mod column_block;
pub mod config;
pub mod dictionary;
pub mod durable_subscription;
pub mod eviction;
pub mod flow;
pub mod handler;
pub mod identity;
pub mod identity_attribute;
pub mod migration;
pub mod name;
pub mod namespace;
pub mod policy;
pub mod primary_key;
pub mod procedure;
pub mod queue;
pub mod relationship;
pub mod reliance;
pub mod resolve;
pub mod ringbuffer;
pub mod row_settings;
pub mod row_shape;
pub mod sequence;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
pub mod view;
pub mod vtable;
pub mod windowed_view_group;

use std::sync::Arc;

use reifydb_model::interface::catalog::vtable::VTable;

use crate::cache::CatalogCache;

#[derive(Debug, Clone)]
pub struct Catalog {
	pub(crate) cache: CatalogCache,
}

impl Catalog {
	pub fn new(cache: CatalogCache) -> Self {
		Self {
			cache,
		}
	}

	pub fn testing() -> Self {
		Self::new(CatalogCache::new())
	}

	pub fn cache(&self) -> &CatalogCache {
		&self.cache
	}

	pub fn register_vtable_user(&self, def: Arc<VTable>) -> Result<(), ValueError> {
		self.cache.register_vtable_user(def)
	}
}

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::config::{ConfigKey, GetConfig},
};
use reifydb_value::{error::ValueError, value::Value};

impl GetConfig for Catalog {
	fn get_config(&self, key: ConfigKey) -> Value {
		self.cache.get_config(key)
	}

	fn get_config_at(&self, key: ConfigKey, version: CommitVersion) -> Value {
		self.cache.get_config_at(key, version)
	}
}
