// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::deserializer::KeyDeserializer, row::pod::EncodedPodRow};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::{
	key::{
		operator::{
			keyspace::columns_width,
			state::{GroupStateKey, OperatorStateKey, group::GroupId, group_key::GroupStateRange},
			traits::Keyspace,
		},
		row::sorted::{SORT_RUN_MARKER, SORT_RUN_ZERO, encode_sort_run, read_sort_run_bytes},
		typed::{
			Key,
			direction::Direction,
			layout::{KeyColumnType, KeyLayout, KeyValue},
		},
	},
	state::{batch::StateBatch, timer::StateStore},
};

pub trait SuffixBytes: Key {
	fn to_suffix_bytes(&self) -> Vec<u8>;

	fn from_suffix_bytes(bytes: &[u8]) -> Option<Self>
	where
		Self: Sized;

	fn from_suffix_prefix(prefix: &[u8], fill: u8) -> Option<Self>
	where
		Self: Sized;
}

impl<T: KeyLayout> SuffixBytes for T {
	fn to_suffix_bytes(&self) -> Vec<u8> {
		let values = self.key_values();
		let mut out = Vec::with_capacity(columns_width(T::COLUMNS));
		for (value, column) in values.iter().zip(T::COLUMNS) {
			push_key_value(&mut out, value, column.direction);
		}
		out
	}

	fn from_suffix_bytes(bytes: &[u8]) -> Option<Self> {
		let mut values = Vec::with_capacity(T::COLUMNS.len());
		let mut rest = bytes;
		for column in T::COLUMNS {
			if column.ty == KeyColumnType::Tail {
				if column.direction == Direction::Desc {
					return None;
				}
				values.push(KeyValue::Tail(rest.to_vec()));
				rest = &[];
				continue;
			}
			if column.ty == KeyColumnType::Bytes {
				if column.direction == Direction::Desc {
					return None;
				}
				let mut de = KeyDeserializer::from_bytes(rest);
				values.push(KeyValue::Bytes(read_sort_run_bytes(&mut de)?));
				rest = &rest[rest.len() - de.remaining()..];
				continue;
			}
			let width = column.ty.width();
			if rest.len() < width {
				return None;
			}
			let (head, tail) = rest.split_at(width);
			values.push(key_value_from_bytes(column.ty, column.direction, head)?);
			rest = tail;
		}
		if !rest.is_empty() {
			return None;
		}
		T::from_key_values(&values)
	}

	fn from_suffix_prefix(prefix: &[u8], fill: u8) -> Option<Self> {
		let mut values = Vec::with_capacity(T::COLUMNS.len());
		let mut rest = prefix;
		let mut cut = false;
		for column in T::COLUMNS {
			if column.ty == KeyColumnType::Tail {
				if column.direction == Direction::Desc {
					return None;
				}
				match cut {
					true => values.push(KeyValue::Tail(filled_bytes(fill))),
					false => values.push(KeyValue::Tail(rest.to_vec())),
				}
				cut = true;
				rest = &[];
				continue;
			}
			if column.ty == KeyColumnType::Bytes {
				if column.direction == Direction::Desc {
					return None;
				}
				if cut || rest.is_empty() {
					cut = true;
					values.push(KeyValue::Bytes(filled_bytes(fill)));
					continue;
				}
				let mut de = KeyDeserializer::from_bytes(rest);
				match read_sort_run_bytes(&mut de) {
					Some(bytes) => {
						values.push(KeyValue::Bytes(bytes));
						rest = &rest[rest.len() - de.remaining()..];
					}
					None if fill == 0x00 => {
						cut = true;
						values.push(KeyValue::Bytes(cut_sort_run(rest)?));
						rest = &[];
					}
					None => return None,
				}
				continue;
			}
			let width = column.ty.width();
			let mut field = vec![fill; width];
			if !cut {
				let taken = rest.len().min(width);
				field[..taken].copy_from_slice(&rest[..taken]);
				cut = taken < width;
				rest = &rest[taken..];
			}
			values.push(key_value_from_bytes(column.ty, column.direction, &field)?);
		}
		if !rest.is_empty() {
			return None;
		}
		T::from_key_values(&values)
	}
}

fn filled_bytes(fill: u8) -> Vec<u8> {
	match fill {
		0x00 => Vec::new(),
		_ => vec![fill],
	}
}

fn cut_sort_run(bytes: &[u8]) -> Option<Vec<u8>> {
	let mut run = Vec::with_capacity(bytes.len());
	let mut at = 0;
	while at < bytes.len() {
		if bytes[at] != SORT_RUN_MARKER {
			run.push(bytes[at]);
			at += 1;
			continue;
		}
		match bytes.get(at + 1) {
			None => break,
			Some(&SORT_RUN_ZERO) => run.push(0x00),
			Some(_) => return None,
		}
		at += 2;
	}
	Some(run)
}

fn push_key_value(out: &mut Vec<u8>, value: &KeyValue, direction: Direction) {
	let start = out.len();
	match value {
		KeyValue::U8(v) => out.push(*v),
		KeyValue::U64(v) => out.extend_from_slice(&v.to_be_bytes()),
		KeyValue::Blob16(v) => out.extend_from_slice(v),
		KeyValue::Blob24(v) => out.extend_from_slice(v),
		KeyValue::Bytes(v) => {
			assert!(direction == Direction::Asc, "a variable-length key column must be ascending");
			encode_sort_run(v, out);
		}
		KeyValue::Tail(v) => {
			assert!(direction == Direction::Asc, "a variable-length key column must be ascending");
			out.extend_from_slice(v);
		}
	}
	if direction == Direction::Desc {
		for byte in &mut out[start..] {
			*byte = !*byte;
		}
	}
}

fn key_value_from_bytes(ty: KeyColumnType, direction: Direction, bytes: &[u8]) -> Option<KeyValue> {
	let flipped = direction == Direction::Desc;
	let at = |index: usize| {
		if flipped {
			!bytes[index]
		} else {
			bytes[index]
		}
	};
	match ty {
		KeyColumnType::U8 => (bytes.len() == 1).then(|| KeyValue::U8(at(0))),
		KeyColumnType::U64 => {
			let mut out = [0u8; 8];
			if bytes.len() != out.len() {
				return None;
			}
			for (index, byte) in out.iter_mut().enumerate() {
				*byte = at(index);
			}
			Some(KeyValue::U64(u64::from_be_bytes(out)))
		}
		KeyColumnType::Blob16 => {
			let mut out = [0u8; 16];
			if bytes.len() != out.len() {
				return None;
			}
			for (index, byte) in out.iter_mut().enumerate() {
				*byte = at(index);
			}
			Some(KeyValue::Blob16(out))
		}
		KeyColumnType::Blob24 => {
			let mut out = [0u8; 24];
			if bytes.len() != out.len() {
				return None;
			}
			for (index, byte) in out.iter_mut().enumerate() {
				*byte = at(index);
			}
			Some(KeyValue::Blob24(out))
		}
		KeyColumnType::Bytes => None,
		KeyColumnType::Tail => None,
	}
}

pub fn typed_key<K: Keyspace>(group: GroupId, suffix: &K::Suffix) -> GroupStateKey {
	reifydb_assertions! {
		assert!(
			group == GroupId::ROOT || const { crate::key::operator::traits::group_scoped::<K>() },
			"{} is not group-scoped but was written at group {}: the persistent tier rebuilds the \
			 key through the typed layout, so this row reads back stamped ROOT and collides with every \
			 other group holding the same suffix",
			K::NAME,
			group
		);
	}
	OperatorStateKey::inner_encoded(group, K::ID, suffix.to_suffix_bytes())
}

pub trait TypedStateStore: StateStore {
	fn state_get_in<K>(
		&mut self,
		group: GroupId,
		suffixes: &[K::Suffix],
	) -> Result<Vec<Option<EncodedPodRow>>, ValueError>
	where
		K: Keyspace;

	fn state_batch_in<K>(&mut self, group: GroupId, suffixes: &[K::Suffix]) -> Result<StateBatch, ValueError>
	where
		K: Keyspace;

	fn state_remove_in<K>(&mut self, group: GroupId, suffixes: &[K::Suffix]) -> Result<(), ValueError>
	where
		K: Keyspace;

	fn state_scan_in<K>(
		&mut self,
		group: GroupId,
		from: Bound<&K::Suffix>,
		limit: Option<usize>,
	) -> Result<Vec<(K::Suffix, EncodedPodRow)>, ValueError>
	where
		K: Keyspace;
}

impl<T: StateStore + ?Sized> TypedStateStore for T {
	fn state_get_in<K>(
		&mut self,
		group: GroupId,
		suffixes: &[K::Suffix],
	) -> Result<Vec<Option<EncodedPodRow>>, ValueError>
	where
		K: Keyspace,
	{
		let keys: Vec<GroupStateKey> = suffixes.iter().map(|suffix| typed_key::<K>(group, suffix)).collect();
		self.state_get(&keys)
	}

	fn state_batch_in<K>(&mut self, group: GroupId, suffixes: &[K::Suffix]) -> Result<StateBatch, ValueError>
	where
		K: Keyspace,
	{
		self.state_batch(suffixes.iter().map(|suffix| typed_key::<K>(group, suffix)).collect())
	}

	fn state_remove_in<K>(&mut self, group: GroupId, suffixes: &[K::Suffix]) -> Result<(), ValueError>
	where
		K: Keyspace,
	{
		let keys: Vec<GroupStateKey> = suffixes.iter().map(|suffix| typed_key::<K>(group, suffix)).collect();
		self.state_remove(&keys)
	}

	fn state_scan_in<K>(
		&mut self,
		group: GroupId,
		from: Bound<&K::Suffix>,
		limit: Option<usize>,
	) -> Result<Vec<(K::Suffix, EncodedPodRow)>, ValueError>
	where
		K: Keyspace,
	{
		let range = GroupStateRange::Keyspace {
			group,
			keyspace: K::ID,
			start: match from {
				Bound::Unbounded => Bound::Unbounded,
				Bound::Included(suffix) => Bound::Included(suffix.to_suffix_bytes()),
				Bound::Excluded(suffix) => Bound::Excluded(suffix.to_suffix_bytes()),
			},
			end: Bound::Unbounded,
		};
		let mut out = Vec::new();
		for (key, row) in self.state_page(range, limit)? {
			let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_slice())
				.expect("a group state key must decode as its own framing");
			let suffix = <K::Suffix as SuffixBytes>::from_suffix_bytes(suffix)
				.expect("a stored suffix must decode as the keyspace's own suffix type");
			out.push((suffix, row));
		}
		Ok(out)
	}
}

#[cfg(test)]
mod tests;
