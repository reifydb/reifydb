// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::event::{
	EventListener,
	catalog::{CatalogChangedEvent, CatalogStamp},
};
use reifydb_model::{common::CommitVersion, interface::catalog::id::object::NamespaceId};
use reifydb_rql_graphql::schema::{
	Schema,
	address::{Address, AddressError},
	catalog::Visibility,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::error::ValueError;
use tracing::warn;

#[derive(Clone)]
pub struct SchemaCache {
	stamp: CatalogStamp,
	built: Arc<Mutex<HashMap<NamespaceId, (CommitVersion, Arc<Schema>)>>>,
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
			built: Arc::new(Mutex::new(HashMap::new())),
		}
	}

	pub fn get(
		&self,
		catalog: &Catalog,
		tx: &mut QueryTransaction,
		address: &Address,
	) -> Result<Result<Arc<Schema>, AddressError>, ValueError> {
		let start = match address.start(catalog, &mut Transaction::Query(tx))? {
			Ok(start) => start,
			Err(error) => return Ok(Err(error)),
		};
		let schema = self.schema_from(catalog, tx, start)?;
		Ok(address.check(&schema).map(|_| schema))
	}

	fn schema_from(
		&self,
		catalog: &Catalog,
		tx: &mut QueryTransaction,
		start: NamespaceId,
	) -> Result<Arc<Schema>, ValueError> {
		let version = tx.version();
		if self.stamp.may_read(version, false)
			&& let Some((built, schema)) = self.built.lock().get(&start)
			&& self.stamp.may_use(*built, version)
		{
			return Ok(schema.clone());
		}
		let schema =
			Schema::from_catalog(catalog, &mut Transaction::Query(tx), Visibility::WithReadPolicy, start)?;
		for left_out in schema.left_out() {
			warn!("not in the GraphQL schema: {left_out}");
		}
		let schema = Arc::new(schema);
		if self.stamp.may_store(version, false) {
			let mut built = self.built.lock();
			built.retain(|_, (version, _)| self.stamp.is_fresh(*version));
			built.insert(start, (version, schema.clone()));
		}
		Ok(schema)
	}
}

impl EventListener<CatalogChangedEvent> for SchemaCache {
	fn on(&self, event: &CatalogChangedEvent) {
		self.stamp.record(*event.version());
	}
}
