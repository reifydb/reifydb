// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::internal_error;
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec};
use rusqlite::{Connection, ToSql};

use crate::tier::{
	RangeBatch, RangeCursor, RawEntry,
	persistent::sqlite::{
		query::build_range_query,
		storage::{SqlitePersistentStorage, TABLE_NAME},
	},
};

impl SqlitePersistentStorage {
	#[inline]
	pub(crate) fn forward_bounds(
		&self,
		cursor: &RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
		let effective_start = match cursor.last_key() {
			Some(last) => Bound::Excluded(last.as_slice().to_vec()),
			None => bound_to_owned(start),
		};
		(effective_start, bound_to_owned(end))
	}

	#[inline]
	pub(crate) fn query_forward(
		&self,
		conn: &Connection,
		effective_start: &Bound<Vec<u8>>,
		end_owned: &Bound<Vec<u8>>,
		batch_size: usize,
	) -> Result<Option<Vec<RawEntry>>, ValueError> {
		let start_ref = bound_as_ref(effective_start);
		let end_ref = bound_as_ref(end_owned);
		let (query, params) = build_range_query(TABLE_NAME, start_ref, end_ref, false, batch_size + 1);

		let mut stmt = match conn.prepare_cached(&query) {
			Ok(stmt) => stmt,
			Err(e) if e.to_string().contains("no such table") => {
				return Ok(None);
			}
			Err(e) => return Err(internal_error!("Failed to prepare query: {}", e)),
		};

		let params_refs: Vec<&dyn ToSql> = params.iter().map(|p| p as &dyn ToSql).collect();

		let entries: Vec<RawEntry> = stmt
			.query_map(params_refs.as_slice(), |row| {
				let key: Vec<u8> = row.get(0)?;
				let value: Option<Vec<u8>> = row.get(1)?;
				Ok(RawEntry {
					key: EncodedKey::new(key),
					value: value.map(CowVec::new),
				})
			})
			.map_err(|e| internal_error!("Failed to query range: {}", e))?
			.filter_map(|r| r.ok())
			.collect();

		Ok(Some(entries))
	}

	#[inline]
	pub(crate) fn advance_forward_cursor(&self, cursor: &mut RangeCursor, batch: &RangeBatch) {
		reifydb_assertions! {
			if let (Some(prev), Some(first)) = (cursor.last_key(), batch.entries.first()) {
				let prev_key = prev.as_slice();
				let first_key = first.key.as_slice();
				assert!(
					first_key > prev_key,
					"forward range scan yielded a first key not strictly greater than the previous batch's last key, so paging re-emits or reorders rows and a consumer reading the stream sees duplicates or moves backwards (prev_last={:?} batch_first={:?})",
					prev_key,
					first_key
				);
			}
		}

		if let Some(last_entry) = batch.entries.last() {
			cursor.advance(last_entry.key.clone());
		}
		if !batch.has_more {
			cursor.finish();
		}
	}

	#[inline]
	pub(crate) fn reverse_bounds(
		&self,
		cursor: &RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
		let effective_end = match cursor.last_key() {
			Some(last) => Bound::Excluded(last.as_slice().to_vec()),
			None => bound_to_owned(end),
		};
		(bound_to_owned(start), effective_end)
	}

	#[inline]
	pub(crate) fn query_reverse(
		&self,
		conn: &Connection,
		start_owned: &Bound<Vec<u8>>,
		effective_end: &Bound<Vec<u8>>,
		batch_size: usize,
	) -> Result<Option<Vec<RawEntry>>, ValueError> {
		let start_ref = bound_as_ref(start_owned);
		let end_ref = bound_as_ref(effective_end);
		let (query, params) = build_range_query(TABLE_NAME, start_ref, end_ref, true, batch_size + 1);

		let mut stmt = match conn.prepare_cached(&query) {
			Ok(stmt) => stmt,
			Err(e) if e.to_string().contains("no such table") => {
				return Ok(None);
			}
			Err(e) => return Err(internal_error!("Failed to prepare query: {}", e)),
		};

		let params_refs: Vec<&dyn ToSql> = params.iter().map(|p| p as &dyn ToSql).collect();

		let entries: Vec<RawEntry> = stmt
			.query_map(params_refs.as_slice(), |row| {
				let key: Vec<u8> = row.get(0)?;
				let value: Option<Vec<u8>> = row.get(1)?;
				Ok(RawEntry {
					key: EncodedKey::new(key),
					value: value.map(CowVec::new),
				})
			})
			.map_err(|e| internal_error!("Failed to query range: {}", e))?
			.filter_map(|r| r.ok())
			.collect();

		Ok(Some(entries))
	}

	#[inline]
	pub(crate) fn advance_reverse_cursor(&self, cursor: &mut RangeCursor, batch: &RangeBatch) {
		reifydb_assertions! {
			if let (Some(prev), Some(first)) = (cursor.last_key(), batch.entries.first()) {
				let prev_key = prev.as_slice();
				let first_key = first.key.as_slice();
				assert!(
					first_key < prev_key,
					"reverse range scan yielded a first key not strictly less than the previous batch's last key, so descending paging re-emits or reorders rows and a consumer reading the stream sees duplicates or moves forwards (prev_last={:?} batch_first={:?})",
					prev_key,
					first_key
				);
			}
		}

		if let Some(last_entry) = batch.entries.last() {
			cursor.advance(last_entry.key.clone());
		}
		if !batch.has_more {
			cursor.finish();
		}
	}
}

pub(crate) fn trim_to_batch(entries: Vec<RawEntry>, batch_size: usize) -> RangeBatch {
	let has_more = entries.len() > batch_size;
	let entries = if has_more {
		entries.into_iter().take(batch_size).collect()
	} else {
		entries
	};
	RangeBatch {
		entries,
		has_more,
	}
}

fn bound_as_ref(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
	match bound {
		Bound::Included(v) => Bound::Included(v.as_slice()),
		Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn bound_to_owned(bound: Bound<&[u8]>) -> Bound<Vec<u8>> {
	match bound {
		Bound::Included(v) => Bound::Included(v.to_vec()),
		Bound::Excluded(v) => Bound::Excluded(v.to_vec()),
		Bound::Unbounded => Bound::Unbounded,
	}
}
