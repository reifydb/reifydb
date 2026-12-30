// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::event::{
	EventListener,
	catalog::{CatalogChangedEvent, CatalogStamp},
};
use reifydb_model::common::CommitVersion;
use reifydb_rql_graphql::schema::{Schema, catalog::Visibility};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::error::ValueError;
use tracing::warn;

#[derive(Clone)]
pub struct SchemaCache {
	stamp: CatalogStamp,
	built: Arc<Mutex<Option<(CommitVersion, Arc<Schema>)>>>,
}

impl Default for SchemaCache {
	fn default() -> Self {
		Self::new()
	}
}

impl SchemaCache {
	pub fn new() -> Self {
		Self {
			stamp: CatalogStamp::new(),
			built: Arc::new(Mutex::new(None)),
		}
	}

	pub fn get(&self, catalog: &Catalog, tx: &mut QueryTransaction) -> Result<Arc<Schema>, ValueError> {
		let version = tx.version();
		if self.stamp.may_read(version, false)
			&& let Some((built, schema)) = self.built.lock().as_ref()
			&& self.stamp.is_fresh(*built)
		{
			return Ok(schema.clone());
		}
		let schema = Schema::from_catalog(catalog, &mut Transaction::Query(tx), Visibility::WithReadPolicy)?;
		for left_out in schema.left_out() {
			warn!("not in the GraphQL schema: {left_out}");
		}
		let schema = Arc::new(schema);
		if self.stamp.may_store(version, false) {
			*self.built.lock() = Some((version, schema.clone()));
		}
		Ok(schema)
	}
}

impl EventListener<CatalogChangedEvent> for SchemaCache {
	fn on(&self, event: &CatalogChangedEvent) {
		self.stamp.record(*event.version());
	}
}
