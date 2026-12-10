// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{event::EventBus, interface::catalog::id::object::NamespaceId};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::error::ValueError;

use super::ensure_namespace;
use crate::{cache::CatalogCache, catalog::Catalog};

pub fn bootstrap_subscription(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let catalog_api = Catalog::new(catalog.clone());
	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id())?,
		single.clone(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	let exists = catalog_api
		.find_namespace_by_path(&mut Transaction::Query(&mut qt), "system::subscription::queue")?
		.is_some();
	drop(qt);
	if exists {
		return Ok(());
	}

	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
		"system::subscription::queue",
		"queue",
		NamespaceId::SYSTEM_SUBSCRIPTION,
	)?;
	admin.commit()?;
	Ok(())
}
