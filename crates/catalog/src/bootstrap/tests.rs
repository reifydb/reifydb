// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::bytes::RowBuilder;
use reifydb_core::{
	common::CommitVersion,
	interface::{catalog::config::ConfigKey, store::EntryKind},
	key::config::ConfigStorageKey,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_commit::store::CommitStore;
use reifydb_value::value::Value;

use super::read_configs;
use crate::store::config::shape::config;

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
