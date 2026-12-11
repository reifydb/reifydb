// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod index_id;
pub mod store;

use std::{
	collections::{HashMap, HashSet},
	hash::Hash,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use dashmap::{DashMap, DashSet};
use index_id::IndexId;
use postcard::to_stdvec;
use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::dictionary::Dictionary,
	internal_error,
	key::catalog::dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{
	error::ValueError,
	util::hash::xxh3_128,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::ValueType,
	},
};

use crate::dictionary::{
	error::DictionaryError,
	store::{DictEntryWrite, DictionaryStore},
};

const CACHE_CAPACITY: usize = 65_536;

#[derive(Debug)]
pub struct InternOutcome {
	pub id: DictionaryEntryId,
	pub created: bool,
}

#[derive(Clone)]
pub struct DictionaryAllocatorRegistry {
	inner: Arc<Inner>,
}

struct Inner {
	slots: DashMap<DictionaryId, Arc<DictSlot>>,
	dropped: DashSet<DictionaryId>,
	store: Arc<dyn DictionaryStore>,
}

enum Counter {
	Narrow(AtomicU64),
	Wide(Mutex<u128>),
}

impl Counter {
	fn new(id_type: &ValueType) -> Self {
		match id_type {
			ValueType::Uint128 => Counter::Wide(Mutex::new(0u128)),
			_ => Counter::Narrow(AtomicU64::new(0)),
		}
	}

	fn next(&self) -> Option<u128> {
		match self {
			Counter::Narrow(counter) => {
				let prev = counter.fetch_add(1, Ordering::SeqCst);
				prev.checked_add(1).map(|next| next as u128)
			}
			Counter::Wide(counter) => {
				let mut guard = counter.lock();
				let next = (*guard).checked_add(1)?;
				*guard = next;
				Some(next)
			}
		}
	}

	fn current(&self) -> u128 {
		match self {
			Counter::Narrow(counter) => counter.load(Ordering::SeqCst) as u128,
			Counter::Wide(counter) => *counter.lock(),
		}
	}

	fn raise_to(&self, seed: u128) {
		match self {
			Counter::Narrow(counter) => {
				counter.fetch_max(seed.min(u64::MAX as u128) as u64, Ordering::SeqCst);
			}
			Counter::Wide(counter) => {
				let mut guard = counter.lock();
				if *guard < seed {
					*guard = seed;
				}
			}
		}
	}
}

struct DictSlot {
	counter: Counter,
	seeded: AtomicBool,
	alloc: Mutex<()>,
	cache: DashMap<[u8; 16], CacheEntry>,
	values: DashMap<u128, Arc<[u8]>>,
}

impl DictSlot {
	fn new(id_type: &ValueType) -> Self {
		Self {
			counter: Counter::new(id_type),
			seeded: AtomicBool::new(false),
			alloc: Mutex::new(()),
			cache: DashMap::new(),
			values: DashMap::new(),
		}
	}
}

struct CacheEntry {
	id: u128,
	value: Arc<[u8]>,
}

fn cache_into_slot(slot: &DictSlot, hash: [u8; 16], id: u128, value: Arc<[u8]>) {
	if slot.cache.len() >= CACHE_CAPACITY {
		slot.cache.clear();
	}
	if slot.values.len() >= CACHE_CAPACITY {
		slot.values.clear();
	}
	slot.cache.insert(
		hash,
		CacheEntry {
			id,
			value: value.clone(),
		},
	);
	slot.values.insert(id, value);
}

impl DictionaryAllocatorRegistry {
	pub fn new(store: Arc<dyn DictionaryStore>) -> Self {
		Self {
			inner: Arc::new(Inner {
				slots: DashMap::new(),
				dropped: DashSet::new(),
				store,
			}),
		}
	}

	pub fn intern_batch(
		&self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<InternOutcome>, ValueError> {
		for (position, value) in values.iter().enumerate() {
			if let Value::None {
				..
			} = value
			{
				return Err(internal_error!(
					"dictionary {} ({:?}) cannot intern a none at {}",
					dictionary.name,
					dictionary.id,
					position
				));
			}
			let found_type = value.get_type();
			let same = match (&found_type, &dictionary.value_type) {
				(ValueType::Decimal {
					..
				}, ValueType::Decimal {
					..
				}) => true,
				(found, declared) => found == declared,
			};
			if !same {
				return Err(internal_error!(
					"dictionary {} ({:?}) cannot intern a {} at {}",
					dictionary.name,
					dictionary.id,
					found_type,
					position
				));
			}
		}
		let serialized = serialize_values(dictionary, values)?;
		let hashes: Vec<[u8; 16]> = serialized.iter().map(|bytes| xxh3_128(bytes).0.to_be_bytes()).collect();

		let mut resolved: Vec<Option<u128>> = vec![None; values.len()];
		let mut pending: HashMap<[u8; 16], usize> = HashMap::new();
		let slot = self.slot(dictionary);
		let mut guard = None;

		for index in 0..values.len() {
			let hash = hashes[index];
			if let Some(entry) = slot.cache.get(&hash) {
				if entry.value.as_ref() != serialized[index].as_slice() {
					return Err(DictionaryError::HashCollision {
						dictionary: dictionary.id,
						hash,
					}
					.into());
				}
				resolved[index] = Some(entry.id);
				continue;
			}
			if let Some(&first) = pending.get(&hash) {
				if serialized[first] != serialized[index] {
					return Err(DictionaryError::HashCollision {
						dictionary: dictionary.id,
						hash,
					}
					.into());
				}
				continue;
			}
			guard.get_or_insert_with(|| slot.alloc.lock());
			let entry_key = DictionaryEntryKey::encoded(dictionary.id, hash);
			match self.inner.store.read_committed(&entry_key)? {
				Some(existing) => {
					let id = decode_entry_id(dictionary, &serialized[index], hash, &existing)?;
					cache_into_slot(&slot, hash, id, Arc::from(serialized[index].as_slice()));
					resolved[index] = Some(id);
				}
				None => {
					pending.insert(hash, index);
				}
			}
		}

		let missing: Vec<usize> = (0..values.len()).filter(|index| resolved[*index].is_none()).collect();
		if missing.is_empty() {
			return outcomes(dictionary, resolved, &HashSet::new());
		}

		self.seed_if_needed(dictionary, &slot)?;

		if self.inner.dropped.contains(&dictionary.id) {
			return Err(DictionaryError::Dropped {
				dictionary: dictionary.id,
			}
			.into());
		}

		let fresh = missing.iter().map(|&index| hashes[index]).collect::<HashSet<_>>().len() as u128;
		let current = slot.counter.current();
		if let Some(last) = current.checked_add(fresh)
			&& DictionaryEntryId::from_u128(last, dictionary.id_type.clone()).is_err()
		{
			for planned in 1..=fresh {
				DictionaryEntryId::from_u128(current + planned, dictionary.id_type.clone())?;
			}
		}

		let mut allocated: HashMap<[u8; 16], u128> = HashMap::new();
		let mut writes: Vec<DictEntryWrite> = Vec::new();
		let mut created_ids: HashSet<u128> = HashSet::new();

		for &index in &missing {
			let hash = hashes[index];
			if let Some(&id) = allocated.get(&hash) {
				resolved[index] = Some(id);
				continue;
			}
			let id = slot.counter.next().ok_or(DictionaryError::Exhausted {
				dictionary: dictionary.id,
			})?;
			allocated.insert(hash, id);
			writes.push(entry_write(dictionary, &serialized[index], hash, id));
			created_ids.insert(id);
			resolved[index] = Some(id);
		}

		self.inner.store.commit_entries(dictionary.id, &writes)?;

		for &index in &missing {
			let hash = hashes[index];
			let id = allocated[&hash];
			cache_into_slot(&slot, hash, id, Arc::from(serialized[index].as_slice()));
		}

		outcomes(dictionary, resolved, &created_ids)
	}

	pub fn find(
		&self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		let serialized = serialize_values(dictionary, values)?;
		let (firsts, slot_of) = distinct_indexes(serialized.iter().map(Vec::as_slice));
		let mut answers: Vec<Option<DictionaryEntryId>> = Vec::with_capacity(firsts.len());
		for index in firsts {
			answers.push(self.find_one(dictionary, &serialized[index])?);
		}
		Ok(slot_of.into_iter().map(|distinct| answers[distinct]).collect())
	}

	pub fn get_batch(&self, dictionary: &Dictionary, ids: &[u128]) -> Result<Vec<Option<Arc<[u8]>>>, ValueError> {
		let (firsts, slot_of) = distinct_indexes(ids.iter().copied());
		let mut answers: Vec<Option<Arc<[u8]>>> = Vec::with_capacity(firsts.len());
		for index in firsts {
			answers.push(self.get_one(dictionary, ids[index])?);
		}
		Ok(slot_of.into_iter().map(|distinct| answers[distinct].clone()).collect())
	}

	fn find_one(
		&self,
		dictionary: &Dictionary,
		value_bytes: &[u8],
	) -> Result<Option<DictionaryEntryId>, ValueError> {
		self.refuse_dropped(dictionary)?;
		let hash = xxh3_128(value_bytes).0.to_be_bytes();

		if let Some(slot) = self.inner.slots.get(&dictionary.id)
			&& let Some(entry) = slot.cache.get(&hash)
		{
			if entry.value.as_ref() != value_bytes {
				return Err(DictionaryError::HashCollision {
					dictionary: dictionary.id,
					hash,
				}
				.into());
			}
			return Ok(Some(DictionaryEntryId::from_u128(entry.id, dictionary.id_type.clone())?));
		}

		let entry_key = DictionaryEntryKey::encoded(dictionary.id, hash);
		match self.inner.store.read_committed(&entry_key)? {
			Some(existing) => {
				let id = decode_entry_id(dictionary, value_bytes, hash, &existing)?;
				let slot = self.slot(dictionary);
				cache_into_slot(&slot, hash, id, Arc::from(value_bytes));
				Ok(Some(DictionaryEntryId::from_u128(id, dictionary.id_type.clone())?))
			}
			None => Ok(None),
		}
	}

	fn get_one(&self, dictionary: &Dictionary, id: u128) -> Result<Option<Arc<[u8]>>, ValueError> {
		self.refuse_dropped(dictionary)?;
		if let Some(value) = self.resolve_value(dictionary.id, id) {
			return Ok(Some(value));
		}

		let index_key = DictionaryEntryIndexKey::encoded(dictionary.id, id);
		match self.inner.store.read_committed(&index_key)? {
			Some(existing) => {
				let value: Arc<[u8]> = Arc::from(&existing[..]);
				self.cache_value(dictionary, id, value.clone());
				Ok(Some(value))
			}
			None => Ok(None),
		}
	}

	fn slot(&self, dictionary: &Dictionary) -> Arc<DictSlot> {
		self.inner
			.slots
			.entry(dictionary.id)
			.or_insert_with(|| Arc::new(DictSlot::new(&dictionary.id_type)))
			.clone()
	}

	fn seed_if_needed(&self, dictionary: &Dictionary, slot: &DictSlot) -> Result<(), ValueError> {
		if slot.seeded.load(Ordering::Acquire) {
			return Ok(());
		}
		let seed = self.inner.store.index_id_max(dictionary.id)?.map_or(0, IndexId::id);
		slot.counter.raise_to(seed);
		slot.seeded.store(true, Ordering::Release);
		Ok(())
	}

	pub fn resolve_value(&self, dictionary: DictionaryId, id: u128) -> Option<Arc<[u8]>> {
		let slot = self.inner.slots.get(&dictionary)?;
		let value = slot.values.get(&id)?;
		Some(value.clone())
	}

	pub fn cache_value(&self, dictionary: &Dictionary, id: u128, value: Arc<[u8]>) {
		let slot = self.slot(dictionary);
		if slot.values.len() >= CACHE_CAPACITY {
			slot.values.clear();
		}
		slot.values.insert(id, value);
	}

	pub fn begin_drop(&self, dictionary: DictionaryId) {
		self.inner.dropped.insert(dictionary);
	}

	pub fn evict(&self, dictionary: DictionaryId) {
		self.inner.slots.remove(&dictionary);
	}

	fn refuse_dropped(&self, dictionary: &Dictionary) -> Result<(), ValueError> {
		if self.inner.dropped.contains(&dictionary.id) {
			return Err(DictionaryError::Dropped {
				dictionary: dictionary.id,
			}
			.into());
		}
		Ok(())
	}

	pub fn cached_entries(&self) -> (usize, u64) {
		let mut count = 0usize;
		let mut bytes = 0u64;
		for slot in self.inner.slots.iter() {
			for entry in slot.cache.iter() {
				count += 1;
				bytes += entry.value.len() as u64 + 16;
			}
		}
		(count, bytes)
	}
}

fn outcomes(
	dictionary: &Dictionary,
	resolved: Vec<Option<u128>>,
	created_ids: &HashSet<u128>,
) -> Result<Vec<InternOutcome>, ValueError> {
	resolved.into_iter()
		.map(|id| {
			let id = id.expect("every interned value must resolve to an id");
			Ok(InternOutcome {
				id: DictionaryEntryId::from_u128(id, dictionary.id_type.clone())?,
				created: created_ids.contains(&id),
			})
		})
		.collect()
}

fn serialize_values(dictionary: &Dictionary, values: &[Value]) -> Result<Vec<Vec<u8>>, ValueError> {
	values.iter()
		.map(|value| {
			let canonical = match (value, dictionary.value_type.scale()) {
				(Value::Decimal(decimal), Some(scale)) => {
					Value::Decimal(decimal.rescale(scale.value()).ok_or_else(|| {
						DictionaryError::ScaleLoss {
							dictionary: dictionary.id,
							value: decimal.to_string(),
							scale: scale.value(),
						}
					})?)
				}
				_ => value.clone(),
			};
			Ok(to_stdvec(&canonical).expect("failed to serialize dictionary value"))
		})
		.collect()
}

fn distinct_indexes<K: Hash + Eq>(keys: impl Iterator<Item = K>) -> (Vec<usize>, Vec<usize>) {
	let mut seen: HashMap<K, usize> = HashMap::new();
	let mut firsts: Vec<usize> = Vec::new();
	let mut slot_of: Vec<usize> = Vec::new();
	for (index, key) in keys.enumerate() {
		let distinct = *seen.entry(key).or_insert_with(|| {
			firsts.push(index);
			firsts.len() - 1
		});
		slot_of.push(distinct);
	}
	(firsts, slot_of)
}

fn decode_entry_id(
	dictionary: &Dictionary,
	value_bytes: &[u8],
	hash: [u8; 16],
	existing: &EncodedBytes,
) -> Result<u128, ValueError> {
	if existing.len() < 16 {
		return Err(DictionaryError::TruncatedEntry {
			dictionary: dictionary.id,
			hash,
			len: existing.len(),
		}
		.into());
	}
	if &existing[16..] != value_bytes {
		return Err(DictionaryError::HashCollision {
			dictionary: dictionary.id,
			hash,
		}
		.into());
	}
	Ok(u128::from_be_bytes(existing[..16].try_into().unwrap()))
}

fn entry_write(dictionary: &Dictionary, value_bytes: &[u8], hash: [u8; 16], id: u128) -> DictEntryWrite {
	let mut entry_value = Vec::with_capacity(16 + value_bytes.len());
	entry_value.extend_from_slice(&id.to_be_bytes());
	entry_value.extend_from_slice(value_bytes);

	DictEntryWrite {
		entry_key: DictionaryEntryKey::new(dictionary.id, hash),
		entry_value: EncodedPodRow::new(&entry_value),
		index_key: DictionaryEntryIndexKey::new(dictionary.id, id),
		index_value: EncodedPodRow::new(value_bytes),
	}
}

#[cfg(test)]
mod tests;
