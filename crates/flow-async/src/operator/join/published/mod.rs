// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::{HashMap, HashSet},
	mem::take,
	slice::from_ref,
};

use reifydb_codec::row::{
	operator::state::{decode, encode},
	pod::EncodedPodRow,
};
use reifydb_macro::operator_state;
use reifydb_model::{
	key::{
		operator::{
			keyspace::join::{JoinPin, JoinPinSuffix, JoinPublished},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::{join::ContentVersion, typed::typed_key},
};
use reifydb_value::{error::ValueError, reifydb_assertions, value::row_number::RowNumber};

use crate::{error::FlowAsyncError, operator::host::HostContext};

pub(crate) mod context;
mod ledger;

const TAG_JOINED: u8 = 0;
const TAG_UNMATCHED: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublishedRight {
	Row(RowNumber),
	Unmatched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Published {
	pub(crate) right: PublishedRight,
	pub(crate) version: ContentVersion,
	pub(crate) row_number: RowNumber,
}

#[operator_state]
#[derive(Clone)]
struct Pin {
	refs: u64,

	stashed: Option<Vec<u8>>,
}

#[operator_state]
#[derive(Clone, Copy, Debug, PartialEq)]
struct PublishedEntry {
	tag: u8,

	right: u64,

	version: u64,

	row_number: u64,
}

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct PublishedSet {
	entries: Vec<PublishedEntry>,
}

type Cache<T> = RefCell<HashMap<GroupStateKey, (Option<T>, bool)>>;

#[derive(Default)]
pub(crate) struct PublishedLedger {
	sets: Cache<PublishedSet>,
	pins: Cache<Pin>,
	written: RefCell<Vec<GroupStateKey>>,
}

fn cached<T: Clone>(
	host: &mut dyn HostContext,
	cache: &Cache<T>,
	key: &GroupStateKey,
	decode: fn(&EncodedPodRow) -> Result<T, ValueError>,
) -> Result<Option<T>, ValueError> {
	if let Some((value, _)) = cache.borrow().get(key) {
		return Ok(value.clone());
	}
	let value = host.state_get(from_ref(key))?.pop().flatten().map(|row| decode(&row)).transpose()?;
	cache.borrow_mut().insert(key.clone(), (value.clone(), false));
	Ok(value)
}

fn load<T>(
	host: &mut dyn HostContext,
	cache: &Cache<T>,
	mut keys: Vec<GroupStateKey>,
	decode: fn(&EncodedPodRow) -> Result<T, ValueError>,
) -> Result<(), ValueError> {
	let mut seen = HashSet::with_capacity(keys.len());
	keys.retain(|key| !cache.borrow().contains_key(key) && seen.insert(key.clone()));
	if keys.is_empty() {
		return Ok(());
	}
	let rows = host.state_get(&keys)?;
	let mut cache = cache.borrow_mut();
	for (key, row) in keys.into_iter().zip(rows) {
		cache.insert(key, (row.map(|row| decode(&row)).transpose()?, false));
	}
	Ok(())
}

impl PublishedLedger {
	pub(crate) fn new() -> Self {
		Self::default()
	}

	fn hold<T>(&self, cache: &Cache<T>, key: GroupStateKey, value: Option<T>) {
		let mut cache = cache.borrow_mut();
		if !cache.get(&key).is_some_and(|(_, written)| *written) {
			self.written.borrow_mut().push(key.clone());
		}
		cache.insert(key, (value, true));
	}

	pub(crate) fn flush(&self, host: &mut dyn HostContext) -> Result<(), ValueError> {
		let written = take(&mut *self.written.borrow_mut());
		let mut sets = self.sets.borrow_mut();
		let mut pins = self.pins.borrow_mut();
		let mut rows = Vec::new();
		let mut removes = Vec::new();
		for key in written {
			let row = if let Some((set, written)) = sets.get_mut(&key) {
				*written = false;
				set.as_ref().map(encode_published_set).transpose()?
			} else if let Some((pin, written)) = pins.get_mut(&key) {
				*written = false;
				pin.as_ref().map(encode_pin).transpose()?
			} else {
				None
			};
			match row {
				Some(row) => rows.push((key, row)),
				None => removes.push(key),
			}
		}
		if !rows.is_empty() {
			host.state_set(rows)?;
		}
		if !removes.is_empty() {
			host.state_remove(&removes)?;
		}
		Ok(())
	}

	pub(crate) fn read_ahead(
		&self,
		host: &mut dyn HostContext,
		rows: &[(GroupId, RowNumber)],
		rights: &[(GroupId, RowNumber, ContentVersion)],
	) -> Result<(), ValueError> {
		let sets = rows.iter().map(|(group, left)| self.published_key(*group, *left)).collect();
		load(host, &self.sets, sets, decode_published_set)?;
		let mut pins: Vec<GroupStateKey> =
			rights.iter().map(|(group, right, version)| self.pin_key(*group, *right, *version)).collect();
		for (group, left) in rows {
			let set = self.published_set(host, *group, *left)?;
			pins.extend(set.entries.iter().filter(|entry| entry.tag == TAG_JOINED).map(|entry| {
				self.pin_key(*group, RowNumber(entry.right), ContentVersion(entry.version))
			}));
		}
		load(host, &self.pins, pins, decode_pin)
	}

	fn published_key(&self, group: GroupId, left: RowNumber) -> GroupStateKey {
		typed_key::<JoinPublished>(group, &Asc(left))
	}

	fn published_set(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<PublishedSet, ValueError> {
		Ok(cached(host, &self.sets, &self.published_key(group, left), decode_published_set)?
			.unwrap_or_default())
	}

	fn write_published_set(&self, group: GroupId, left: RowNumber, set: &PublishedSet) -> Result<(), ValueError> {
		let key = self.published_key(group, left);
		if set.entries.is_empty() {
			self.hold(&self.sets, key, None);
			return Ok(());
		}
		reifydb_assertions! {
			const MAX_PUBLISHED_FAN_OUT: usize = 1024;
			assert!(
				set.entries.len() <= MAX_PUBLISHED_FAN_OUT,
				"a left row published {} rights; the ledger stores them as one value, so every publish \
				 rewrites the whole list and the join degrades quadratically past {MAX_PUBLISHED_FAN_OUT}",
				set.entries.len()
			);
		}
		self.hold(&self.sets, key, Some(set.clone()));
		Ok(())
	}

	fn pin_key(&self, group: GroupId, right: RowNumber, version: ContentVersion) -> GroupStateKey {
		typed_key::<JoinPin>(
			group,
			&JoinPinSuffix {
				row: Asc(right),
				version: Asc(version),
			},
		)
	}
}

fn right_of(entry: &PublishedEntry) -> Option<PublishedRight> {
	match entry.tag {
		TAG_UNMATCHED => Some(PublishedRight::Unmatched),
		TAG_JOINED => Some(PublishedRight::Row(RowNumber(entry.right))),
		_ => None,
	}
}

fn sort_entries(set: &mut PublishedSet) {
	set.entries.sort_by_key(|entry| (entry.tag, entry.right));
}

fn encode_published_set(set: &PublishedSet) -> Result<EncodedPodRow, ValueError> {
	encode(set).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state: "snapshot published set",
			cause: e.to_string(),
		})
	})
}

fn decode_published_set(row: &EncodedPodRow) -> Result<PublishedSet, ValueError> {
	decode::<PublishedSet>(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state: "snapshot published set",
			cause: e.to_string(),
		})
	})
}

fn encode_pin(pin: &Pin) -> Result<EncodedPodRow, ValueError> {
	encode(pin).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state: "snapshot pin",
			cause: e.to_string(),
		})
	})
}

fn decode_pin(row: &EncodedPodRow) -> Result<Pin, ValueError> {
	decode::<Pin>(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state: "snapshot pin",
			cause: e.to_string(),
		})
	})
}

#[cfg(test)]
mod tests;
