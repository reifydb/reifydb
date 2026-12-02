// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{hash::Hash, marker::PhantomData, slice::from_ref};

use reifydb_codec::row::operator::state::{OperatorState, decode};
use reifydb_core::{
	internal_err,
	key::operator::state::{GroupStateKey, group_key::IntoGroupStateKey, range::row_number_counter_key},
	metrics::heap::HeapSize,
	state::{batch::StateBatch, timer::StateStore},
};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

pub fn mint_row_numbers<S>(store: &mut S, count: u64) -> Result<RowNumber, ValueError>
where
	S: StateStore + ?Sized,
{
	let seed = row_number_seed(store)?;
	store.state_set(vec![(row_number_counter_key(), (seed + count).encode_state()?)])?;
	Ok(RowNumber(seed))
}

#[derive(Debug, Default)]
pub struct RowNumberReserve {
	next: Option<u64>,
}

impl RowNumberReserve {
	pub fn take<S>(&mut self, store: &mut S) -> Result<RowNumber, ValueError>
	where
		S: StateStore + ?Sized,
	{
		let next = match self.next {
			Some(next) => next,
			None => row_number_seed(store)?,
		};
		self.next = Some(next + 1);
		Ok(RowNumber(next))
	}

	pub fn commit<S>(self, store: &mut S) -> Result<(), ValueError>
	where
		S: StateStore + ?Sized,
	{
		match self.next {
			Some(next) => store.state_set(vec![(row_number_counter_key(), next.encode_state()?)]),
			None => Ok(()),
		}
	}
}

fn row_number_seed<S>(store: &mut S) -> Result<u64, ValueError>
where
	S: StateStore + ?Sized,
{
	match store.state_get(from_ref(&row_number_counter_key()))?.pop().flatten() {
		Some(row) => Ok(decode::<u64>(&row)?),
		None => Ok(1),
	}
}

pub fn get<K, V>(store: &mut dyn StateStore, keys: &[K]) -> Result<Vec<Option<V>>, ValueError>
where
	K: Hash + Eq + Clone + HeapSize,
	for<'a> &'a K: IntoGroupStateKey,
	V: Clone + OperatorState + HeapSize,
{
	let encoded: Vec<GroupStateKey> = keys.iter().map(|key| key.into_group_state_key()).collect();
	let rows = store.state_get(&encoded)?;
	if rows.len() != encoded.len() {
		return internal_err!("a batch read answered {} slots for {} keys", rows.len(), encoded.len());
	}
	let mut values = Vec::with_capacity(rows.len());
	for row in rows {
		values.push(match row {
			Some(row) => Some(decode::<V>(&row)?),
			None => None,
		});
	}
	Ok(values)
}

pub fn get_classified<K, V>(store: &mut dyn StateStore, keys: &[K]) -> Result<Vec<Option<V>>, ValueError>
where
	K: Hash + Eq + Clone + HeapSize,
	for<'a> &'a K: IntoGroupStateKey,
	V: Clone + OperatorState + HeapSize,
{
	let encoded: Vec<GroupStateKey> = keys.iter().map(|key| key.into_group_state_key()).collect();
	let rows = store.state_get(&encoded)?;
	if rows.len() != encoded.len() {
		return internal_err!("a batch read answered {} slots for {} keys", rows.len(), encoded.len());
	}
	let mut values = Vec::with_capacity(rows.len());
	for (key, row) in encoded.iter().zip(rows) {
		let (value, pre) = match row {
			Some(row) => (Some(decode::<V>(&row)?), Some(row.byte_size())),
			None => (None, None),
		};
		store.state_classify(key, pre);
		values.push(value);
	}
	Ok(values)
}

pub fn batch<K, V>(store: &mut dyn StateStore, keys: &[K]) -> Result<TypedBatch<V>, ValueError>
where
	K: Hash + Eq + Clone + HeapSize,
	for<'a> &'a K: IntoGroupStateKey,
	V: Clone + OperatorState + HeapSize,
{
	let keys = keys.iter().map(|key| key.into_group_state_key()).collect();
	Ok(TypedBatch {
		batch: store.state_batch(keys)?,
		value: PhantomData,
	})
}

pub struct TypedBatch<V> {
	batch: StateBatch,
	value: PhantomData<V>,
}

impl<V: OperatorState> TypedBatch<V> {
	pub fn set(&mut self, slot: usize, value: &V) -> Result<(), ValueError> {
		self.batch.set(slot, value.encode_state()?);
		Ok(())
	}

	pub fn value(&self, slot: usize) -> Result<Option<V>, ValueError> {
		match self.batch.value(slot) {
			Some(row) => Ok(Some(decode::<V>(row)?)),
			None => Ok(None),
		}
	}

	pub fn remove(&mut self, slot: usize) {
		self.batch.remove(slot);
	}

	pub fn commit(self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		store.state_write_batch(self.batch)
	}
}

pub fn set<K, V>(store: &mut dyn StateStore, entries: Vec<(K, V)>) -> Result<(), ValueError>
where
	K: Hash + Eq + Clone + HeapSize,
	for<'a> &'a K: IntoGroupStateKey,
	V: Clone + OperatorState + HeapSize,
{
	let mut rows = Vec::with_capacity(entries.len());
	for (key, value) in entries {
		rows.push((key.into_group_state_key(), value.encode_state()?));
	}
	store.state_set(rows)
}

pub fn remove<K>(store: &mut dyn StateStore, keys: &[K]) -> Result<(), ValueError>
where
	K: Hash + Eq + Clone + HeapSize,
	for<'a> &'a K: IntoGroupStateKey,
{
	let encoded: Vec<GroupStateKey> = keys.iter().map(|key| key.into_group_state_key()).collect();
	store.state_remove(&encoded)
}

#[cfg(test)]
mod tests;
