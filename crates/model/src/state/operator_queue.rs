// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{marker::PhantomData, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_value::error::ValueError;

use crate::{
	key::operator::{
		keyspace::operator_queue::{DueOperatorQueueKey, OperatorQueueKey},
		state::KeyspaceId,
	},
	state::typed::SuffixBytes,
};

pub type OperatorQueueEntry = (EncodedKey, EncodedPodRow);

pub trait OperatorQueueAccess {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError>;

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError>;

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError>;

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError>;

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError>;
}

pub struct DueOperatorQueue<K>(PhantomData<K>);

impl<K: DueOperatorQueueKey> DueOperatorQueue<K> {
	pub fn arm(
		store: &mut dyn OperatorQueueAccess,
		entries: Vec<(K::Key, EncodedPodRow)>,
	) -> Result<(), ValueError> {
		if entries.is_empty() {
			return Ok(());
		}
		let rows =
			entries.into_iter().map(|(key, row)| (EncodedKey::new(key.to_suffix_bytes()), row)).collect();
		store.operator_queue_push(K::ID, rows)
	}

	pub fn remove(store: &mut dyn OperatorQueueAccess, keys: &[K::Key]) -> Result<(), ValueError> {
		if keys.is_empty() {
			return Ok(());
		}
		let keys: Vec<EncodedKey> = keys.iter().map(|key| EncodedKey::new(key.to_suffix_bytes())).collect();
		store.operator_queue_remove(K::ID, &keys)
	}

	pub fn pop_range(
		store: &mut dyn OperatorQueueAccess,
		from: Bound<&K::Due>,
		through: &K::Due,
		limit: usize,
	) -> Result<Vec<(K::Key, EncodedPodRow)>, ValueError> {
		let from = from.map(lead_of::<K>);
		let through = lead_of::<K>(through);
		let popped = store.operator_queue_pop(K::ID, from.as_ref().map(Vec::as_slice), &through, limit)?;
		Ok(popped.into_iter().map(|(key, row)| (typed::<K>(&key), row)).collect())
	}

	pub fn pop_due(
		store: &mut dyn OperatorQueueAccess,
		cut: &K::Due,
		limit: usize,
	) -> Result<Vec<(K::Key, EncodedPodRow)>, ValueError> {
		Self::pop_range(store, Bound::Unbounded, cut, limit)
	}

	pub fn earliest(store: &mut dyn OperatorQueueAccess) -> Result<Option<K::Key>, ValueError> {
		Ok(store.operator_queue_first(K::ID, Bound::Unbounded)?.map(|(key, _)| typed::<K>(&key)))
	}

	pub fn earliest_from(store: &mut dyn OperatorQueueAccess, from: &K::Due) -> Result<Option<K::Key>, ValueError> {
		let from = lead_of::<K>(from);
		Ok(store.operator_queue_first(K::ID, Bound::Included(&from))?.map(|(key, _)| typed::<K>(&key)))
	}
}

fn lead_of<K: DueOperatorQueueKey>(due: &K::Due) -> Vec<u8> {
	let mut bytes = K::at(due).to_suffix_bytes();
	bytes.truncate(K::lead_len(&bytes));
	bytes
}

fn typed<K: OperatorQueueKey>(key: &EncodedKey) -> K::Key {
	K::Key::from_suffix_bytes(key.as_slice())
		.unwrap_or_else(|| panic!("{} key of {} bytes does not decode", K::NAME, key.len()))
}
