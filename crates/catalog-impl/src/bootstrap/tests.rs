// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::EventBus;
use reifydb_model::{
	interface::catalog::{namespace::Namespace, token::Token},
	key::identity::TokenByValueKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_testing::engine::create_test_transactions;
use reifydb_transaction_api::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::value::{datetime::DateTime, identity::IdentityId};

use super::{
	bootstrap_root_namespaces, bootstrap_system_objects, load_catalog_cache, token::bootstrap_token_value_keys,
};
use crate::{CatalogStore, cache::CatalogCache, store::token::token_value_hash};

fn admin_of(multi: &MultiTransaction, single: &SingleTransaction, eventbus: &EventBus) -> AdminTransaction {
	AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id()).unwrap(),
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(multi.runtime_context())),
	)
}

fn find_in(multi: &MultiTransaction, single: &SingleTransaction, value: &str) -> Option<Token> {
	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id()).unwrap(),
		single.clone(),
		Arc::new(TransactionContext::system(multi.runtime_context())),
	);
	CatalogStore::find_token_by_value(&mut Transaction::Query(&mut qt), value).unwrap()
}

fn stored_namespaces(multi: &MultiTransaction, single: &SingleTransaction) -> Vec<Namespace> {
	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id()).unwrap(),
		single.clone(),
		Arc::new(TransactionContext::system(multi.runtime_context())),
	);
	CatalogStore::list_namespaces_all(&mut Transaction::Query(&mut qt)).unwrap()
}

fn assert_caches_every_stored_namespace(multi: &MultiTransaction, single: &SingleTransaction, catalog: &CatalogCache) {
	let version = multi.version().unwrap();
	for namespace in stored_namespaces(multi, single) {
		let cached = catalog.find_namespace_by_name_at(namespace.name(), version);
		assert_eq!(cached, Some(namespace));
	}
}

#[test]
fn a_first_start_caches_the_root_namespaces_it_creates() {
	// Without the cached copy every later bootstrap lookup scans all stored namespaces.
	let (multi, single, eventbus, runtime, _scope) = create_test_transactions();
	let catalog = CatalogCache::new();

	bootstrap_root_namespaces(&multi, &single, &catalog, &eventbus, &runtime).unwrap();

	assert!(!stored_namespaces(&multi, &single).is_empty(), "a first start must create the root namespaces");
	assert_caches_every_stored_namespace(&multi, &single, &catalog);
}

#[test]
fn a_restart_keeps_the_namespaces_of_the_first_start() {
	// A restart must find the stored namespaces, otherwise it would create or rename them again.
	let (multi, single, eventbus, runtime, _scope) = create_test_transactions();
	let first = CatalogCache::new();
	bootstrap_system_objects(&multi, &single, &first, &eventbus, &runtime).unwrap();
	assert_caches_every_stored_namespace(&multi, &single, &first);
	let stored = stored_namespaces(&multi, &single);

	let restarted = CatalogCache::new();
	load_catalog_cache(&multi, &single, &restarted, &runtime).unwrap();
	let before = multi.version().unwrap();
	bootstrap_root_namespaces(&multi, &single, &restarted, &eventbus, &runtime).unwrap();
	assert_eq!(multi.version().unwrap(), before, "a restart must not write the root namespaces again");
	bootstrap_system_objects(&multi, &single, &restarted, &eventbus, &runtime).unwrap();

	assert_eq!(stored_namespaces(&multi, &single), stored);
	assert_caches_every_stored_namespace(&multi, &single, &restarted);
}

#[test]
fn backfill_links_a_token_stored_without_its_value_row() {
	let (multi, single, eventbus, runtime, _scope) = create_test_transactions();
	let mut admin = admin_of(&multi, &single, &eventbus);
	let stored = CatalogStore::create_token(&mut admin, "rptr_old", IdentityId::root(), None, DateTime::default())
		.unwrap();
	admin.remove(vec![(TokenByValueKey::new(token_value_hash("rptr_old")).into(), None)]).unwrap();
	admin.commit().unwrap();
	assert_eq!(find_in(&multi, &single, "rptr_old"), None, "the setup must leave the token without its value row");

	bootstrap_token_value_keys(&multi, &single, &eventbus, &runtime).unwrap();

	assert_eq!(find_in(&multi, &single, "rptr_old"), Some(stored));
}

#[test]
fn backfill_commits_nothing_when_every_token_is_linked() {
	let (multi, single, eventbus, runtime, _scope) = create_test_transactions();
	let mut admin = admin_of(&multi, &single, &eventbus);
	CatalogStore::create_token(&mut admin, "rptr_new", IdentityId::root(), None, DateTime::default()).unwrap();
	admin.commit().unwrap();
	let before = multi.version().unwrap();

	bootstrap_token_value_keys(&multi, &single, &eventbus, &runtime).unwrap();

	assert_eq!(multi.version().unwrap(), before);
}
