// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap, mem::take, slice::from_ref};

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	operator::state::{decode, encode},
	pod::EncodedPodRow,
};
use reifydb_core::{
	interface::change::Diff,
	internal_err,
	key::{
		operator::{
			keyspace::join::{JoinPin, JoinPinSuffix, JoinPublished},
			state::{GroupId, GroupStateKey},
		},
		typed::direction::Asc,
	},
	state::{join::ContentVersion, typed::typed_key},
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::{cowvec::CowVec, hash::Hash128},
	value::{row_number::RowNumber, system_columns::require_row_numbers},
};

use crate::{
	error::FlowAsyncError,
	operator::{
		host::HostContext,
		join::{
			Identity,
			operator::JoinOperator,
			store::Store,
			strategy::{
				UpdateKeys,
				hash::{columns_from_block, decode_runs, stream_join_blocks_encoded},
				latest::winning_right_row,
			},
		},
		state_access::mint_row_numbers,
	},
};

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
		let mut sets = take(&mut *self.sets.borrow_mut());
		let mut pins = take(&mut *self.pins.borrow_mut());
		let mut rows = Vec::new();
		let mut removes = Vec::new();
		for key in written {
			let row = match sets.remove(&key) {
				Some((set, _)) => set.map(|set| encode_published_set(&set)).transpose()?,
				None => pins
					.remove(&key)
					.and_then(|(pin, _)| pin)
					.map(|pin| encode_pin(&pin))
					.transpose()?,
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

	pub(crate) fn publish(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
		content: &EncodedBytes,
	) -> Result<(RowNumber, bool), ValueError> {
		self.publish_as(host, group, left, right, content, None)
	}

	pub(crate) fn publish_as(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
		content: &EncodedBytes,
		reuse: Option<RowNumber>,
	) -> Result<(RowNumber, bool), ValueError> {
		let version = ContentVersion::of(content);
		let mut set = self.published_set(host, group, left)?;
		let published =
			match set.entries.iter().position(|entry| entry.tag == TAG_JOINED && entry.right == right.0) {
				Some(index) => {
					let previous = ContentVersion(set.entries[index].version);
					let row_number = RowNumber(set.entries[index].row_number);
					if previous == version {
						return Ok((row_number, false));
					}
					self.unpin(host, group, right, previous)?;
					set.entries[index].version = version.0;
					(row_number, false)
				}
				None => {
					let row_number = match reuse {
						Some(id) => id,
						None => mint_row_numbers(host, 1)?,
					};
					set.entries.push(PublishedEntry {
						tag: TAG_JOINED,
						right: right.0,
						version: version.0,
						row_number: row_number.0,
					});
					(row_number, true)
				}
			};
		sort_entries(&mut set);
		self.write_published_set(group, left, &set)?;
		self.pin(host, group, right, version)?;
		Ok(published)
	}

	pub(crate) fn published(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<Vec<Published>, ValueError> {
		Ok(self.published_set(host, group, left)?
			.entries
			.iter()
			.filter_map(|entry| {
				right_of(entry).map(|right| Published {
					right,
					version: ContentVersion(entry.version),
					row_number: RowNumber(entry.row_number),
				})
			})
			.collect())
	}

	pub(crate) fn publish_unmatched(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(RowNumber, bool), ValueError> {
		self.publish_unmatched_as(host, group, left, None)
	}

	pub(crate) fn publish_unmatched_as(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		reuse: Option<RowNumber>,
	) -> Result<(RowNumber, bool), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		if let Some(entry) = set.entries.iter().find(|entry| entry.tag == TAG_UNMATCHED) {
			return Ok((RowNumber(entry.row_number), false));
		}
		let row_number = match reuse {
			Some(id) => id,
			None => mint_row_numbers(host, 1)?,
		};
		set.entries.push(PublishedEntry {
			tag: TAG_UNMATCHED,
			right: 0,
			version: 0,
			row_number: row_number.0,
		});
		sort_entries(&mut set);
		self.write_published_set(group, left, &set)?;
		Ok((row_number, true))
	}

	pub(crate) fn release_unmatched(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		set.entries.retain(|entry| entry.tag != TAG_UNMATCHED);
		self.write_published_set(group, left, &set)
	}

	pub(crate) fn release_all(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		let held = set.entries.len();
		let mut joined: Vec<(RowNumber, ContentVersion)> = Vec::new();
		set.entries.retain(|entry| match right_of(entry) {
			Some(PublishedRight::Row(right)) => {
				joined.push((right, ContentVersion(entry.version)));
				false
			}
			Some(PublishedRight::Unmatched) => false,
			None => true,
		});
		if set.entries.len() == held {
			return Ok(());
		}
		self.write_published_set(group, left, &set)?;
		for (right, version) in joined {
			self.unpin(host, group, right, version)?;
		}
		Ok(())
	}

	pub(crate) fn release(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
	) -> Result<Option<EncodedBytes>, ValueError> {
		let mut set = self.published_set(host, group, left)?;
		let Some(index) =
			set.entries.iter().position(|entry| entry.tag == TAG_JOINED && entry.right == right.0)
		else {
			return Ok(None);
		};
		let version = ContentVersion(set.entries.remove(index).version);
		self.write_published_set(group, left, &set)?;
		self.unpin(host, group, right, version)
	}

	pub(crate) fn stash(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		content: &EncodedBytes,
	) -> Result<(), ValueError> {
		let version = ContentVersion::of(content);
		let key = self.pin_key(group, right, version);
		let Some(mut pin) = cached(host, &self.pins, &key, decode_pin)? else {
			return Ok(());
		};
		if pin.stashed.is_some() {
			return Ok(());
		}
		pin.stashed = Some(content.0.to_vec());
		self.hold(&self.pins, key, Some(pin));
		Ok(())
	}

	fn pin(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		version: ContentVersion,
	) -> Result<(), ValueError> {
		let key = self.pin_key(group, right, version);
		let mut pin = cached(host, &self.pins, &key, decode_pin)?.unwrap_or(Pin {
			refs: 0,
			stashed: None,
		});
		pin.refs += 1;
		self.hold(&self.pins, key, Some(pin));
		Ok(())
	}

	fn unpin(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		version: ContentVersion,
	) -> Result<Option<EncodedBytes>, ValueError> {
		let key = self.pin_key(group, right, version);
		let Some(mut pin) = cached(host, &self.pins, &key, decode_pin)?.filter(|pin| pin.refs > 0) else {
			return internal_err!(
				"an unpin of right row {} found no live reference; every published pair holds one, so the \
				 count has drifted and the stashed bytes a later withdraw needs are gone",
				right.0
			);
		};
		pin.refs -= 1;
		let content = pin.stashed.clone().map(|bytes| EncodedBytes(CowVec::new(bytes)));
		match pin.refs {
			0 => self.hold(&self.pins, key, None),
			_ => self.hold(&self.pins, key, Some(pin)),
		}
		Ok(content)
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

pub(crate) struct PublishedJoinContext<'a> {
	pub(crate) ledger: &'a PublishedLedger,
	pub(crate) operator: &'a JoinOperator,
	pub(crate) right_store: &'a Store,
}

pub(crate) fn publish_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &RecordBatch,
	left_indices: &[usize],
	outer: bool,
) -> Result<Vec<Diff>, ValueError> {
	if left_indices.is_empty() {
		return Ok(Vec::new());
	}
	let group = ctx.right_store.group_of(key_hash);
	let row_numbers = require_row_numbers(left)?;
	let left_numbers: Vec<RowNumber> = left_indices.iter().map(|&idx| row_numbers[idx]).collect();

	let mut diffs =
		stream_join_blocks_encoded(host, ctx.right_store, key_hash, true, |host, opposite, encoded| {
			let opposite_indices: Vec<usize> = (0..opposite.num_rows()).collect();
			if opposite_indices.is_empty() {
				return Ok(Vec::new());
			}
			reifydb_assertions! {
				assert!(
					encoded.len() == opposite_indices.len(),
					"the ledger walks {} encoded rights while the cartesian walks {} opposite rows; \
					 the two must stay aligned by index or every published pair takes another \
					 pair's row number",
					encoded.len(),
					opposite_indices.len()
				);
			}
			let mut carried = Vec::with_capacity(left_numbers.len() * encoded.len());
			for left_number in &left_numbers {
				for (right_number, content) in encoded {
					carried.push(ctx.ledger.publish(
						host,
						group,
						*left_number,
						*right_number,
						content,
					)?);
				}
			}
			let joined = ctx.operator.join_columns_cartesian(
				host,
				left,
				left_indices,
				opposite,
				&opposite_indices,
				Identity::Carried(&carried),
			)?;
			Ok(joined.published())
		})?;

	if !diffs.is_empty() || !outer {
		ctx.ledger.flush(host)?;
		return Ok(diffs);
	}
	let mut carried = Vec::with_capacity(left_numbers.len());
	for left_number in &left_numbers {
		carried.push(ctx.ledger.publish_unmatched(host, group, *left_number)?);
	}
	ctx.ledger.flush(host)?;
	diffs.extend(ctx
		.operator
		.unmatched_left_columns_batch(host, left, left_indices, Identity::Carried(&carried))?
		.published());
	Ok(diffs)
}

pub(crate) fn withdraw_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &RecordBatch,
	left_idx: usize,
) -> Result<Vec<Diff>, ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	let left_number = require_row_numbers(left)?[left_idx];
	let mut withdrawals = Vec::new();
	let mut block = Vec::new();
	for entry in ctx.ledger.published(host, group, left_number)? {
		let right_number = match entry.right {
			PublishedRight::Unmatched => {
				ctx.ledger.release_unmatched(host, group, left_number)?;
				withdrawals.push((entry.row_number, None));
				continue;
			}
			PublishedRight::Row(right_number) => right_number,
		};
		let released = ctx.ledger.release(host, group, left_number, right_number)?;
		let content = match released {
			Some(stashed) => Some(stashed),
			None => ctx.right_store.get_row_in(host, group, right_number)?,
		};
		let Some(content) = content else {
			return internal_err!(
				"left row {} published right row {} but neither its stashed bytes nor the stored row \
				 exist, so the published row can never be withdrawn",
				left_number.0,
				right_number.0
			);
		};
		withdrawals.push((entry.row_number, Some(block.len())));
		block.push((right_number, content));
	}
	ctx.ledger.flush(host)?;

	let runs = decode_runs(host, ctx.right_store, block)?;
	let mut indexes = Vec::new();
	for (run, columns) in runs.iter().enumerate() {
		indexes.extend((0..columns.num_rows()).map(|row| (run, row)));
	}
	let mut out = Vec::new();
	for (row_number, index) in withdrawals {
		let carried = [(row_number, false)];
		match index {
			None => {
				let unmatched = ctx.operator.unmatched_left_columns(
					host,
					left,
					left_idx,
					Identity::Carried(&carried),
				)?;
				out.extend(unmatched.withdrawn());
			}
			Some(index) => {
				let (run, row) = indexes[index];
				let joined = ctx.operator.join_columns_cartesian(
					host,
					left,
					&[left_idx],
					&runs[run],
					&[row],
					Identity::Carried(&carried),
				)?;
				out.extend(joined.withdrawn());
			}
		}
	}
	Ok(out)
}

pub(crate) fn resync_joined(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	keys: UpdateKeys,
	pre: &RecordBatch,
	post: &RecordBatch,
	left_idx: usize,
	outer: bool,
) -> Result<Vec<Diff>, ValueError> {
	let mut out = withdraw_joined(host, ctx, keys.pre, pre, left_idx)?;
	out.extend(publish_joined(host, ctx, keys.post, post, &[left_idx], outer)?);
	Ok(out)
}

pub(crate) fn publish_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	left: &RecordBatch,
	left_indices: &[usize],
	outer: bool,
	reuse: Option<RowNumber>,
) -> Result<Option<RecordBatch>, ValueError> {
	if left_indices.is_empty() {
		return Ok(None);
	}
	let group = ctx.right_store.group_of(key_hash);
	let row_numbers = require_row_numbers(left)?;
	let left_numbers: Vec<RowNumber> = left_indices.iter().map(|&idx| row_numbers[idx]).collect();

	let Some((number, content, slot)) = winning_right_row(host, ctx.right_store, group)? else {
		if !outer {
			return Ok(None);
		}
		let mut ids = Vec::with_capacity(left_numbers.len());
		for left_number in &left_numbers {
			ids.push(ctx.ledger.publish_unmatched_as(host, group, *left_number, reuse)?.0);
		}
		ctx.ledger.flush(host)?;
		return Ok(Some(ctx.operator.unmatched_left_latest(left, left_indices, &ids)?));
	};

	let mut ids = Vec::with_capacity(left_numbers.len());
	for left_number in &left_numbers {
		ids.push(ctx.ledger.publish_as(host, group, *left_number, number, &content, reuse)?.0);
	}
	ctx.ledger.flush(host)?;
	Ok(Some(ctx.operator.join_left_with_slot(left, left_indices, &slot, &ids)?))
}

pub(crate) fn withdraw_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	group: GroupId,
	left: &RecordBatch,
	left_idx: usize,
) -> Result<Option<(RecordBatch, RowNumber)>, ValueError> {
	let left_number = require_row_numbers(left)?[left_idx];
	for entry in ctx.ledger.published(host, group, left_number)? {
		let right_number = match entry.right {
			PublishedRight::Unmatched => {
				ctx.ledger.release_unmatched(host, group, left_number)?;
				ctx.ledger.flush(host)?;
				let columns =
					ctx.operator.unmatched_left_latest(left, &[left_idx], &[entry.row_number])?;
				return Ok(Some((columns, entry.row_number)));
			}
			PublishedRight::Row(right_number) => right_number,
		};
		let released = ctx.ledger.release(host, group, left_number, right_number)?;
		let content = match released {
			Some(stashed) => Some(stashed),
			None => match winning_right_row(host, ctx.right_store, group)? {
				Some((held, content, _)) if held == right_number => Some(content),
				_ => None,
			},
		};
		let Some(content) = content else {
			return internal_err!(
				"left row {} published right row {} but neither its stashed bytes nor the winning slot \
				 hold it, so the published row can never be withdrawn",
				left_number.0,
				right_number.0
			);
		};
		ctx.ledger.flush(host)?;
		let slot = columns_from_block(host, ctx.right_store, vec![(right_number, content)])?;
		let columns = ctx.operator.join_left_with_slot(left, &[left_idx], &slot, &[entry.row_number])?;
		return Ok(Some((columns, entry.row_number)));
	}
	ctx.ledger.flush(host)?;
	Ok(None)
}

pub(crate) fn current_published_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	group: GroupId,
	left: RowNumber,
) -> Result<Option<(RecordBatch, RowNumber)>, ValueError> {
	let Some((number, content, slot)) = winning_right_row(host, ctx.right_store, group)? else {
		return Ok(None);
	};
	let mut records = ctx.ledger.published(host, group, left)?;
	ctx.ledger.flush(host)?;
	let Some(entry) = records.pop() else {
		return Ok(None);
	};
	if !records.is_empty()
		|| entry.right != PublishedRight::Row(number)
		|| entry.version != ContentVersion::of(&content)
	{
		return Ok(None);
	}
	Ok(Some((slot, entry.row_number)))
}

pub(crate) fn stash_slot(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
) -> Result<(), ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	match winning_right_row(host, ctx.right_store, group)? {
		Some((number, content, _)) => {
			ctx.ledger.stash(host, group, number, &content)?;
			ctx.ledger.flush(host)
		}
		None => Ok(()),
	}
}

pub(crate) fn stash_right(
	host: &mut dyn HostContext,
	ctx: &PublishedJoinContext,
	key_hash: &Hash128,
	row_number: RowNumber,
) -> Result<(), ValueError> {
	let group = ctx.right_store.group_of(key_hash);
	let Some(content) = ctx.right_store.get_row_in(host, group, row_number)? else {
		return Ok(());
	};
	ctx.ledger.stash(host, group, row_number, &content)?;
	ctx.ledger.flush(host)
}

#[cfg(test)]
mod tests;
