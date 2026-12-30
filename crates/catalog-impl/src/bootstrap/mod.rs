// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog_api::catalog::{
	namespace::NamespaceToCreate, series::SeriesColumnToCreate, table::TableColumnToCreate,
};
use reifydb_core::event::EventBus;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{config::ConfigKey, id::object::NamespaceId, namespace::Namespace},
	key::config::ConfigStorageKey,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_commit::{MultiVersionScope, store::CommitStore};
use reifydb_store_multi::{
	store::multi::{keys::Keys, scan_tiers_latest},
	tier::persistent::MultiPersistentTier,
};
use reifydb_transaction::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};
use tracing::{info, warn};

use crate::{
	CatalogStore,
	cache::{
		CatalogCache,
		load::{CatalogCacheLoader, config::load_configs},
	},
	catalog::CatalogImpl,
	store::config::convert_config,
};

pub mod authentication;
pub mod binding;
pub mod completeness;
pub mod epoch;
pub mod flow;
pub mod identity;
pub mod instruments;
pub mod leftover;
pub mod lifecycle;
pub mod metric;
pub mod policy;
pub mod proc;
pub mod procedure;
pub mod profiler;
pub mod runtime;
pub mod store;
pub mod token;

pub fn bootstrap_system_objects(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	bootstrap_root_namespaces(multi, single, catalog, eventbus, runtime)?;
	identity::bootstrap_identities(multi, single, catalog, eventbus, runtime)?;
	token::bootstrap_token_value_keys(multi, single, eventbus, runtime)?;
	procedure::bootstrap_system_procedures(multi, single, catalog, eventbus, runtime)?;
	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	binding::bootstrap_system_bindings(catalog, &mut admin)?;
	authentication::bootstrap_system_authentication(catalog, &mut admin)?;
	metric::bootstrap_metric_ringbuffers(catalog, &mut admin)?;
	profiler::bootstrap_profiler(catalog, &mut admin)?;
	runtime::bootstrap_runtime(catalog, &mut admin)?;
	proc::bootstrap_proc(catalog, &mut admin)?;
	store::bootstrap_store(catalog, &mut admin)?;
	instruments::bootstrap_instruments(catalog, &mut admin)?;
	epoch::bootstrap_epoch(catalog, &mut admin)?;
	lifecycle::bootstrap_lifecycle(catalog, &mut admin)?;
	flow::bootstrap_flow(catalog, &mut admin)?;
	completeness::bootstrap_completeness(catalog, &mut admin)?;
	admin.commit()?;
	policy::bootstrap_call_policies(multi, single, eventbus, runtime)?;
	load_catalog_cache(multi, single, catalog, runtime)?;
	leftover::remove_dropped_leftovers(multi, single, runtime)?;
	Ok(())
}

pub fn bootstrap_root_namespaces(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	if CatalogStore::find_namespace(&mut Transaction::Admin(&mut admin), NamespaceId::SYSTEM)?.is_some() {
		admin.rollback()?;
		return Ok(());
	}
	for namespace in [Namespace::system(), Namespace::default()] {
		catalog_api.create_namespace_with_id(
			&mut admin,
			namespace.id(),
			NamespaceToCreate {
				namespace_fragment: None,
				name: namespace.name().to_string(),
				local_name: namespace.local_name().to_string(),
				parent_id: namespace.parent_id(),
				token: None,
				grpc: None,
			},
		)?;
	}
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_QUEUE,
		"system::queue",
		"queue",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_FLOW,
		"system::flow",
		"flow",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_ENUM,
		"system::enum",
		"enum",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_EVENT,
		"system::event",
		"event",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_VIRTUAL_TABLE,
		"system::virtual_table",
		"virtual_table",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_ROW_SHAPE,
		"system::row_shape",
		"row_shape",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_POLICY,
		"system::policy",
		"policy",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_SUBSCRIPTION,
		"system::subscription",
		"subscription",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
		"system::subscription::queue",
		"queue",
		NamespaceId::SYSTEM_SUBSCRIPTION,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_PRIMARY_KEY,
		"system::primary_key",
		"primary_key",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_COLUMN,
		"system::column",
		"column",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_IDENTITY,
		"system::identity",
		"identity",
		NamespaceId::SYSTEM,
	)?;
	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_WINDOWED_VIEW_GROUP,
		"system::windowed_view_group",
		"windowed_view_group",
		NamespaceId::SYSTEM,
	)?;
	admin.commit()?;
	Ok(())
}

pub fn reject_duplicate_configs(configs: &[(ConfigKey, Value)]) {
	let mut seen: HashSet<ConfigKey> = HashSet::with_capacity(configs.len());
	for (key, _) in configs {
		assert!(seen.insert(*key), "bootstrap config {key:?} set more than once");
	}
}

pub fn seed_bootstrap_configs(
	multi: &MultiTransaction,
	catalog: &CatalogCache,
	configs: &[(ConfigKey, Value)],
) -> Result<(), ValueError> {
	reject_duplicate_configs(configs);
	if !configs.is_empty() {
		let version = multi.version()?;
		for (key, value) in configs {
			catalog.set_config(*key, version, value.clone())?;
		}
	}
	#[cfg(reifydb_assertions)]
	catalog.clear_pending_config_overrides();
	Ok(())
}

pub fn apply_bootstrap_configs(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	configs: &[(ConfigKey, Value)],
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	reject_duplicate_configs(configs);
	if configs.is_empty() {
		return Ok(());
	}

	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);

	let catalog_api = CatalogImpl::new(catalog.clone());
	for (key, value) in configs {
		catalog_api.set_config(&mut admin, *key, value.clone())?;
	}
	admin.commit()?;

	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id())?,
		single.clone(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	load_configs(&mut Transaction::Query(&mut qt), catalog)?;

	Ok(())
}

pub fn load_catalog_cache(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id())?,
		single.clone(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	CatalogCacheLoader::load_all(&mut Transaction::Query(&mut qt), catalog)?;
	Ok(())
}

pub fn read_configs(
	ctx: &TransactionContext,
	buffer: Option<&CommitStore>,
	persistent: Option<&MultiPersistentTier>,
	keys: &[ConfigKey],
) -> Result<HashMap<ConfigKey, Value>, ValueError> {
	let mut found: HashMap<ConfigKey, Value> = HashMap::new();

	let range = ConfigStorageKey::full_scan();
	let batch = scan_tiers_latest(
		ctx,
		buffer,
		persistent,
		range.encode(),
		MultiVersionScope::AsOf {
			read: CommitVersion(u64::MAX),
		},
		Keys::new(1024),
	)?;

	for multi in batch.items {
		let Some((key, value)) = convert_config(multi) else {
			continue;
		};
		if !keys.contains(&key) {
			continue;
		}
		match key.accept(value) {
			Ok(canonical) => {
				found.insert(key, canonical);
			}
			Err(e) => {
				warn!("ignoring invalid persisted value for {key}: {e}; falling back to default");
			}
		}
	}

	let mut out: HashMap<ConfigKey, Value> = HashMap::with_capacity(keys.len());
	for key in keys {
		let value = found.remove(key).unwrap_or_else(|| key.value_default());
		out.insert(*key, value);
	}
	Ok(out)
}

pub(crate) fn series_col(name: &str, ty: ValueType) -> SeriesColumnToCreate {
	SeriesColumnToCreate {
		name: Fragment::internal(name),
		fragment: Fragment::internal(name),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		dictionary_id: None,
	}
}

pub(crate) fn series_col_optional(name: &str, ty: ValueType) -> SeriesColumnToCreate {
	SeriesColumnToCreate {
		name: Fragment::internal(name),
		fragment: Fragment::internal(name),
		constraint: TypeConstraint::optional_of(ty),
		properties: vec![],
		dictionary_id: None,
	}
}

pub(crate) fn table_col(name: &str, ty: ValueType) -> TableColumnToCreate {
	TableColumnToCreate {
		name: Fragment::internal(name),
		fragment: Fragment::internal(name),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		auto_increment: false,
		dictionary_id: None,
	}
}

pub(crate) fn ensure_namespace(
	catalog_api: &CatalogImpl,
	admin: &mut AdminTransaction,
	id: NamespaceId,
	path: &str,
	local_name: &str,
	parent_id: NamespaceId,
) -> Result<NamespaceId, ValueError> {
	if let Some(ns) = catalog_api.find_namespace_by_path(&mut Transaction::Admin(admin), path)? {
		return Ok(ns.id());
	}

	let ns = catalog_api.create_namespace_with_id(
		admin,
		id,
		NamespaceToCreate {
			namespace_fragment: None,
			name: path.to_string(),
			local_name: local_name.to_string(),
			parent_id,
			token: None,
			grpc: None,
		},
	)?;
	info!("Created {} namespace", path);
	Ok(ns.id())
}

#[cfg(test)]
mod tests;
