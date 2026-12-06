// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice, thread};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::catalog::id::object::NamespaceId;

use super::*;
use crate::dictionary::index_id::IndexId;

#[derive(Default)]
struct MockStoreInner {
	rows: BTreeMap<EncodedKey, EncodedBytes>,
	commits: usize,
}

#[derive(Clone, Default)]
struct MockStore {
	inner: Arc<Mutex<MockStoreInner>>,
}

impl MockStore {
	fn commit_count(&self) -> usize {
		self.inner.lock().commits
	}

	fn contains(&self, key: &EncodedKey) -> bool {
		self.inner.lock().rows.contains_key(key)
	}
}

impl DictionaryStore for MockStore {
	fn read_committed(&self, key: &EncodedKey) -> Result<Option<EncodedBytes>, ValueError> {
		Ok(self.inner.lock().rows.get(key).cloned())
	}

	fn index_id_max(&self, dictionary: DictionaryId) -> Result<Option<IndexId>, ValueError> {
		let inner = self.inner.lock();
		let mut id_max: Option<u128> = None;
		for key in inner.rows.keys() {
			if let Some(decoded) = DictionaryEntryIndexKey::decode(key)
				&& decoded.dictionary == dictionary
			{
				id_max = Some(id_max.map_or(decoded.id, |m: u128| m.max(decoded.id)));
			}
		}
		Ok(id_max.map(IndexId::new))
	}

	fn commit_entries(&self, _dictionary: DictionaryId, writes: &[DictEntryWrite]) -> Result<(), ValueError> {
		let mut inner = self.inner.lock();
		for write in writes {
			inner.rows.insert(write.entry_key.encode(), write.entry_value.clone().into_bytes());
			inner.rows.insert(write.index_key.encode(), write.index_value.clone().into_bytes());
		}
		inner.commits += 1;
		Ok(())
	}
}

fn dict(id_type: ValueType) -> Dictionary {
	Dictionary {
		id: DictionaryId(1),
		namespace: NamespaceId::SYSTEM,
		name: "d".to_string(),
		value_type: ValueType::Utf8,
		id_type,
	}
}

fn utf8(v: &str) -> Value {
	Value::Utf8(v.to_string())
}

fn registry_on(store: &MockStore) -> DictionaryAllocatorRegistry {
	DictionaryAllocatorRegistry::new(Arc::new(store.clone()))
}

fn entry_key_of(d: &Dictionary, value: &Value) -> EncodedKey {
	let bytes = to_stdvec(value).unwrap();
	DictionaryEntryKey::encoded(d.id, xxh3_128(&bytes).0.to_be_bytes())
}

#[test]
fn intern_commits_the_entry_before_returning_the_id() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);
	let value = utf8("wsol");

	assert!(!store.contains(&entry_key_of(&d, &value)), "precondition: nothing is durable yet");

	let outcome = registry.intern_batch(&d, slice::from_ref(&value)).unwrap().remove(0);

	assert!(outcome.created, "a first-seen value must be reported as created");
	assert!(
		store.contains(&entry_key_of(&d, &value)),
		"the entry must already be durable at the moment intern returns its id"
	);
	assert_eq!(store.commit_count(), 1, "the entry must be persisted by exactly one commit");
}

#[test]
fn same_value_shares_one_id_distinct_values_differ() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let a = registry.intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0);
	let b = registry.intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0);
	let c = registry.intern_batch(&d, &[utf8("usdc")]).unwrap().remove(0);

	assert_eq!(a.id, b.id, "the same value must resolve to one id");
	assert!(a.created, "the first sight of a value creates it");
	assert!(!b.created, "the second sight must not create it again");
	assert_ne!(a.id, c.id, "distinct values must get distinct ids");
	assert_eq!(a.id.to_u128(), 1);
	assert_eq!(c.id.to_u128(), 2);
	assert_eq!(store.commit_count(), 2, "only the two first sights commit");
}

#[test]
fn a_cold_registry_resolves_a_durable_value_without_reminting() {
	let store = MockStore::default();
	let d = dict(ValueType::Uint64);

	let first = registry_on(&store).intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0);

	let cold = registry_on(&store);
	let second = cold.intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0);

	assert_eq!(second.id, first.id, "a durable value keeps its id across registries");
	assert!(!second.created, "an already-durable value is not created again");
	assert_eq!(store.commit_count(), 1, "resolving a durable value must not commit anything");
}

#[test]
fn restart_reseeds_the_counter_above_every_issued_id() {
	let store = MockStore::default();
	let d = dict(ValueType::Uint64);

	let ids: Vec<u128> = ["a", "b", "c"]
		.iter()
		.map(|v| registry_on(&store).intern_batch(&d, &[utf8(v)]).unwrap().remove(0).id.to_u128())
		.collect();
	assert_eq!(ids, vec![1, 2, 3]);

	let restarted = registry_on(&store);
	let next = restarted.intern_batch(&d, &[utf8("d")]).unwrap().remove(0);

	assert_eq!(
		next.id.to_u128(),
		4,
		"a restarted registry must continue past the durable maximum, never reissue below it"
	);
}

#[test]
fn a_batch_of_new_values_produces_exactly_one_commit() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let values: Vec<Value> = (0..8).map(|i| utf8(&format!("mint-{i}"))).collect();
	let outcomes = registry.intern_batch(&d, &values).unwrap();

	assert_eq!(outcomes.len(), 8);
	assert!(outcomes.iter().all(|o| o.created));
	assert_eq!(store.commit_count(), 1, "eight first-seen values must cost exactly one commit");
}

#[test]
fn a_batch_dedupes_a_repeated_value_to_one_id() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let outcomes = registry.intern_batch(&d, &[utf8("wsol"), utf8("usdc"), utf8("wsol")]).unwrap();

	assert_eq!(outcomes[0].id, outcomes[2].id, "a repeated value in one batch shares its id");
	assert_ne!(outcomes[0].id, outcomes[1].id);
	assert_eq!(store.commit_count(), 1);
}

#[test]
fn two_threads_interning_the_same_new_value_agree_on_one_id() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let ids: Vec<u128> = thread::scope(|scope| {
		let handles: Vec<_> = (0..8)
			.map(|_| {
				let registry = registry.clone();
				let d = d.clone();
				scope.spawn(move || {
					registry.intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0).id.to_u128()
				})
			})
			.collect();
		handles.into_iter().map(|h| h.join().unwrap()).collect()
	});

	assert!(ids.iter().all(|id| *id == ids[0]), "all threads must agree on one id, got {ids:?}");
	assert_eq!(store.commit_count(), 1, "exactly one thread may commit the entry");
}

#[test]
fn a_hash_collision_is_refused_not_aliased() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let value = utf8("wsol");
	let bytes = to_stdvec(&value).unwrap();
	let hash = xxh3_128(&bytes).0.to_be_bytes();

	let mut poisoned = Vec::with_capacity(16 + 4);
	poisoned.extend_from_slice(&7u128.to_be_bytes());
	poisoned.extend_from_slice(b"other");
	store.inner
		.lock()
		.rows
		.insert(DictionaryEntryKey::encoded(d.id, hash), EncodedPodRow::new(&poisoned).into_bytes());

	let err = registry.intern_batch(&d, slice::from_ref(&value)).unwrap_err();
	assert!(
		err.to_string().to_lowercase().contains("collision"),
		"a hash slot holding different bytes must raise a collision, got: {err}"
	);
}
