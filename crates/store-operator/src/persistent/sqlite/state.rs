// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::{Bound, RangeBounds};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask, range::group_inner_range,
	},
	metrics::scan::record_stored_rows_read,
};
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec};
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::sqlite::{SqlitePersistent, route},
	types::OperatorBatch,
};

impl SqlitePersistent {
	#[instrument(name = "store::operator::persistent::sqlite::state_sizes", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub fn state_sizes(
		&self,
		operator: OperatorId,
		keys: &[&EncodedKey],
	) -> Result<Vec<Option<ByteSize>>, StoreOperatorError> {
		if keys.is_empty() || !self.state_written() {
			return Ok(vec![None; keys.len()]);
		}
		let tables = self.inner.tables.mask(operator);
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(route::read::sizes_many(conn, operator, tables, keys)?
			.into_iter()
			.map(|size| size.map(ByteSize::from_bytes))
			.collect())
	}

	#[instrument(name = "store::operator::persistent::sqlite::get", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub fn get(
		&self,
		operator: OperatorId,
		keys: &[&EncodedKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		if keys.is_empty() || !self.state_written() {
			return Ok(vec![None; keys.len()]);
		}
		let tables = self.inner.tables.mask(operator);
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(route::read::get(conn, operator, tables, keys)?
			.into_iter()
			.map(|bytes| bytes.map(decode_row))
			.collect())
	}

	#[instrument(name = "store::operator::persistent::sqlite::range_batch", level = "trace", skip(self, range), fields(operator = operator.0, batch_size = batch_size))]
	pub fn range_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<OperatorBatch, StoreOperatorError> {
		self.page(operator, range, batch_size, false)
	}

	#[instrument(name = "store::operator::persistent::sqlite::last_batch", level = "trace", skip(self, range), fields(operator = operator.0, batch_size = batch_size))]
	pub fn last_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<OperatorBatch, StoreOperatorError> {
		self.page(operator, range, batch_size, true)
	}

	#[instrument(name = "store::operator::persistent::sqlite::group_page", level = "trace", skip(self, groups, after), fields(operator = operator.0, group_count = groups.len(), batch_size = batch_size))]
	pub fn group_page_after(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		after: Option<&EncodedKey>,
		batch_size: u64,
		mask: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		if groups.is_empty() || !self.state_written() {
			return Ok(OperatorBatch::empty());
		}
		let tables = self.inner.tables.mask(operator);
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let mask = mask.intersect(tables.keyspaces());
		let fetch = batch_size.saturating_add(1);
		let rows = match after {
			None => route::bounded::bounded_in(
				conn,
				operator,
				groups,
				&EncodedKeyRange::all(),
				fetch,
				false,
				mask,
			),
			Some(after) => {
				let mut later = Vec::new();
				let mut rows = Vec::new();
				for group in groups {
					let range = group_inner_range(*group);
					if range.contains(after) {
						let rest = EncodedKeyRange::new(
							Bound::Excluded(after.clone()),
							Bound::Unbounded,
						);
						rows = route::bounded::bounded_in(
							conn,
							operator,
							&[*group],
							&rest,
							fetch,
							false,
							mask,
						);
					} else if matches!(&range.start, Bound::Included(start) | Bound::Excluded(start) if start > after)
					{
						later.push(*group);
					}
				}
				rows.extend(route::bounded::bounded_in(
					conn,
					operator,
					&later,
					&EncodedKeyRange::all(),
					fetch,
					false,
					mask,
				));
				rows.sort_by(|left, right| left.0.as_slice().cmp(right.0.as_slice()));
				rows.truncate(limit_of(fetch));
				rows
			}
		};
		record_stored_rows_read(rows.len() as u64);
		let items: Vec<(GroupStateKey, EncodedPodRow)> = rows
			.into_iter()
			.map(|(key, bytes)| (GroupStateKey::bound_unchecked(key), decode_row(bytes)))
			.collect();
		Ok(into_batch(items, batch_size))
	}

	fn page(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch_size: u64,
		reverse: bool,
	) -> Result<OperatorBatch, StoreOperatorError> {
		if !self.state_written() {
			return Ok(OperatorBatch::empty());
		}
		let tables = self.inner.tables.mask(operator);
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let rows =
			route::bounded::bounded(conn, operator, tables, &range, batch_size.saturating_add(1), reverse);
		record_stored_rows_read(rows.len() as u64);
		let items: Vec<(GroupStateKey, EncodedPodRow)> = rows
			.into_iter()
			.map(|(key, bytes)| (GroupStateKey::bound_unchecked(key), decode_row(bytes)))
			.collect();
		Ok(into_batch(items, batch_size))
	}

	pub fn state_keys_after(
		&self,
		operator: OperatorId,
		keyspace: KeyspaceId,
		after: Option<&EncodedKey>,
		limit: u64,
	) -> Result<Vec<EncodedKey>, StoreOperatorError> {
		if !self.state_written() {
			return Ok(Vec::new());
		}
		let tables = self.inner.tables.mask(operator);
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(route::keys_after(conn, operator, tables, keyspace, after, limit))
	}
}

fn limit_of(batch: u64) -> usize {
	usize::try_from(batch).unwrap_or(usize::MAX)
}

fn into_batch(mut items: Vec<(GroupStateKey, EncodedPodRow)>, batch: u64) -> OperatorBatch {
	let limit = limit_of(batch);
	let has_more = items.len() > limit;
	items.truncate(limit);
	OperatorBatch {
		items,
		has_more,
	}
}

fn decode_row(bytes: Vec<u8>) -> EncodedPodRow {
	EncodedPodRow::from(EncodedBytes(CowVec::new(bytes)))
}
