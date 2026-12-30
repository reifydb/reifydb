// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod authentication;
mod authentication_method;
mod binding;
mod cache;
mod column;
mod column_block;
mod config;
mod dictionary;
mod durable_subscription;
mod eviction;
mod flow;
mod handler;
mod identity;
mod identity_attribute;
mod migration;
mod name;
mod namespace;
mod policy;
mod primary_key;
mod procedure;
mod queue;
mod relationship;
mod resolve;
mod ringbuffer;
mod row_settings;
mod row_shape;
mod sequence;
mod series;
mod sink;
mod source;
mod sumtype;
mod table;
mod test;
mod token;
mod view;
mod vtable;
mod windowed_view_group;

use reifydb_catalog_api::catalog::{CatalogApi, cache::CatalogCacheApi};
use reifydb_transaction_api::interceptor::transaction::PrePublishContext;
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl CatalogApi for CatalogImpl {
	fn cache(&self) -> &dyn CatalogCacheApi {
		&self.cache
	}

	fn cache_published_changes(&self, ctx: &mut PrePublishContext<'_>) -> Result<(), ValueError> {
		CatalogImpl::cache_published_changes(self, ctx)
	}
}
