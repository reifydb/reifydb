// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::bytes::RowBuilder;
use reifydb_core::{
	common::CommitVersion,
	event::EventBus,
	interface::{
		catalog::{config::ConfigKey, token::Token},
		store::EntryKind,
	},
	key::{config::ConfigStorageKey, identity::TokenByValueKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_commit::store::CommitStore;
use reifydb_test_harness::engine::create_test_transactions;
use reifydb_transaction::{
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::value::{Value, datetime::DateTime, identity::IdentityId};

use super::{read_configs, token::bootstrap_token_value_keys};
use crate::{
	CatalogStore,
	store::{config::shape::config, token::token_value_hash},
};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn write_config(buffer: &CommitStore, key: ConfigKey, value: Value, version: CommitVersion) {
	let mut row = config::allocate();
	config::set_value(&mut row, &Value::any(value));
	let key_bytes = ConfigStorageKey::for_key(key);
	let mut batches = HashMap::new();
	batches.insert(EntryKind::Multi, vec![(key_bytes, Some(row.freeze_bytes().0))]);
	buffer.set(version, batches);
}

fn delete_config(buffer: &CommitStore, key: ConfigKey, version: CommitVersion) {
	let key_bytes = ConfigStorageKey::for_key(key);
	let mut batches = HashMap::new();
	batches.insert(EntryKind::Multi, vec![(key_bytes, None)]);
	buffer.set(version, batches);
}

#[test]
fn returns_defaults_when_no_tiers_configured() {
	let keys = [ConfigKey::ThreadsAsync, ConfigKey::ThreadsCoordination, ConfigKey::ThreadsTask];
	let out = read_configs(&system_ctx(), None, None, &keys).unwrap();
	for key in keys {
		assert_eq!(out[&key], key.value_default(), "{key} must fall back to its own default");
	}
}

#[test]
fn returns_defaults_when_buffer_is_empty() {
	let buffer = CommitStore::new();
	let keys = [ConfigKey::ThreadsAsync, ConfigKey::ThreadsCoordination, ConfigKey::ThreadsTask];
	let out = read_configs(&system_ctx(), Some(&buffer), None, &keys).unwrap();
	for key in keys {
		assert_eq!(out[&key], key.value_default(), "{key} must fall back to its own default");
	}
}

#[test]
fn reads_persisted_value_from_buffer() {
	let buffer = CommitStore::new();
	write_config(&buffer, ConfigKey::ThreadsTask, Value::Uint16(8), CommitVersion(1));

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsTask, ConfigKey::ThreadsAsync])
		.unwrap();

	assert_eq!(out[&ConfigKey::ThreadsTask], Value::Uint16(8), "a persisted value must win over the default");
	assert_eq!(
		out[&ConfigKey::ThreadsAsync],
		ConfigKey::ThreadsAsync.value_default(),
		"a key nobody persisted must still read as its own default"
	);
}

#[test]
fn latest_version_wins() {
	let buffer = CommitStore::new();
	write_config(&buffer, ConfigKey::ThreadsCoordination, Value::Uint16(4), CommitVersion(1));
	write_config(&buffer, ConfigKey::ThreadsCoordination, Value::Uint16(16), CommitVersion(5));
	write_config(&buffer, ConfigKey::ThreadsCoordination, Value::Uint16(8), CommitVersion(3));

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsCoordination]).unwrap();

	assert_eq!(out[&ConfigKey::ThreadsCoordination], Value::Uint16(16));
}

#[test]
fn tombstone_returns_default() {
	let buffer = CommitStore::new();
	write_config(&buffer, ConfigKey::ThreadsTask, Value::Uint16(12), CommitVersion(1));
	delete_config(&buffer, ConfigKey::ThreadsTask, CommitVersion(2));

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsTask]).unwrap();

	assert_ne!(out[&ConfigKey::ThreadsTask], Value::Uint16(12), "a tombstoned value must not survive");
	assert_eq!(out[&ConfigKey::ThreadsTask], ConfigKey::ThreadsTask.value_default());
}

#[test]
fn rejects_invalid_persisted_value_and_falls_back_to_default() {
	let buffer = CommitStore::new();
	write_config(&buffer, ConfigKey::ThreadsAsync, Value::Uint16(0), CommitVersion(1));

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsAsync]).unwrap();

	assert_eq!(
		out[&ConfigKey::ThreadsAsync],
		ConfigKey::ThreadsAsync.value_default(),
		"a value the key refuses must not reach the caller"
	);
}

#[test]
fn unrequested_keys_are_ignored() {
	let buffer = CommitStore::new();
	write_config(&buffer, ConfigKey::ThreadsTask, Value::Uint16(8), CommitVersion(1));
	write_config(&buffer, ConfigKey::OracleWindowSize, Value::Uint64(999), CommitVersion(1));

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsTask]).unwrap();

	assert_eq!(out.len(), 1);
	assert_eq!(out[&ConfigKey::ThreadsTask], Value::Uint16(8));
	assert!(!out.contains_key(&ConfigKey::OracleWindowSize));
}

#[test]
fn shape_stays_in_sync_with_set_config_path() {
	let buffer = CommitStore::new();
	let mut row = config::allocate();
	config::set_value(&mut row, &Value::any(Value::Uint16(5)));

	let key_bytes = ConfigStorageKey::for_key(ConfigKey::ThreadsCoordination);
	let mut batches = HashMap::new();
	batches.insert(EntryKind::Multi, vec![(key_bytes, Some(row.freeze_bytes().0))]);
	buffer.set(CommitVersion(1), batches);

	let out = read_configs(&system_ctx(), Some(&buffer), None, &[ConfigKey::ThreadsCoordination]).unwrap();
	assert_eq!(out[&ConfigKey::ThreadsCoordination], Value::Uint16(5));
}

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
