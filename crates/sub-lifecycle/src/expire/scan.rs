// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::shape::RowFamily};
use reifydb_core::interface::store::{EntryKind, MultiVersionRow};
use reifydb_model::{
	key::{any::TaggedKey, bound::TaggedKeyBoundRange},
	lifecycle::class::InstantFloor,
};
use reifydb_store_commit::{MultiVersionScope, RangeCursor, store::CommitStore};
use reifydb_store_multi::tier::persistent::MultiPersistentTier;
use reifydb_transaction_api::{multi::RangeScope, transaction::command::CommandTransaction};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

pub struct ExpiredScan {
	pub expired: Vec<MultiVersionRow<TaggedKey>>,
	pub next_cursor: Option<TaggedKey>,
}

pub type ExpiryCursor = (DateTime, EncodedKey);

pub struct ExpiredIndexScan {
	pub expired: Vec<TaggedKey>,
	pub next_cursor: Option<ExpiryCursor>,
}

pub fn scan_expired_indexed(
	txn: &mut CommandTransaction,
	persistent: &MultiPersistentTier,
	kind: EntryKind,
	family: RowFamily,
	expiry_floor: InstantFloor,
	cursor: Option<&ExpiryCursor>,
	limit: usize,
) -> Result<ExpiredIndexScan, ValueError> {
	let candidates = persistent.expired_keys(
		kind,
		expiry_floor.instant(),
		cursor.map(|(at, key)| (*at, key.as_slice())),
		limit,
	)?;
	let next_cursor = candidates.last().map(|(key, at)| (*at, key.clone()));

	let mut expired = Vec::with_capacity(candidates.len());
	for (key, _) in &candidates {
		let key = TaggedKey::decode(key).expect("an expired index key must decode");
		let Some(row) = txn.get(&[key.clone()])?.pop().flatten() else {
			continue;
		};
		if family.time(&row.bytes).is_some_and(|time| time < expiry_floor.instant()) {
			expired.push(key);
		}
	}

	Ok(ExpiredIndexScan {
		expired,
		next_cursor,
	})
}

pub fn scan_expired_resident(
	txn: &mut CommandTransaction,
	commit: &CommitStore,
	kind: EntryKind,
	family: RowFamily,
	expiry_floor: InstantFloor,
	cursor: &mut RangeCursor,
	limit: usize,
) -> Result<ExpiredIndexScan, ValueError> {
	let scope = MultiVersionScope::AsOf {
		read: txn.version(),
	};
	let batch = commit.range_next(kind, cursor, Bound::Unbounded, Bound::Unbounded, scope, limit);

	let mut expired = Vec::with_capacity(batch.entries.len());
	for entry in batch.entries {
		let Some(value) = &entry.value else {
			continue;
		};
		if !family.time(value).is_some_and(|time| time < expiry_floor.instant()) {
			continue;
		}
		let key = TaggedKey::decode(&entry.key).expect("a resident row key must decode");
		let Some(row) = txn.get(&[key.clone()])?.pop().flatten() else {
			continue;
		};
		if family.time(&row.bytes).is_some_and(|time| time < expiry_floor.instant()) {
			expired.push(key);
		}
	}

	Ok(ExpiredIndexScan {
		expired,
		next_cursor: None,
	})
}

pub fn keyspace_start(range: &TaggedKeyBoundRange) -> EncodedKey {
	match &range.start {
		Bound::Included(bound) | Bound::Excluded(bound) => bound.encode(),
		Bound::Unbounded => EncodedKey::new(Vec::new()),
	}
}

pub fn resume_range(base: &TaggedKeyBoundRange, cursor: Option<&TaggedKey>) -> TaggedKeyBoundRange {
	base.clone().resume_before(cursor)
}

pub fn scan_expired(
	txn: &mut CommandTransaction,
	range: TaggedKeyBoundRange,
	family: RowFamily,
	expiry_floor: InstantFloor,
	limit: usize,
) -> Result<ExpiredScan, ValueError> {
	let mut expired: Vec<MultiVersionRow<TaggedKey>> = Vec::new();
	let mut next_cursor: Option<TaggedKey> = None;

	if limit == 0 {
		return Ok(ExpiredScan {
			expired,
			next_cursor,
		});
	}

	let mut examined = 0usize;
	let mut current: Option<MultiVersionRow<TaggedKey>> = None;

	let mut stream = txn.range_rev_persistence(range, RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let entry = entry?;
		if let Some(cur) = &mut current {
			if cur.key == entry.key {
				if entry.version > cur.version {
					*cur = entry;
				}
				continue;
			}
			let finished = current.take().unwrap();
			let finished_key = finished.key.clone();
			classify(finished, family, expiry_floor, &mut expired);
			examined += 1;
			if examined >= limit {
				next_cursor = Some(finished_key);
				break;
			}
		}
		current = Some(entry);
	}
	drop(stream);

	if let Some(finished) = current.take() {
		classify(finished, family, expiry_floor, &mut expired);
	}

	Ok(ExpiredScan {
		expired,
		next_cursor,
	})
}

fn classify(
	row: MultiVersionRow<TaggedKey>,
	family: RowFamily,
	expiry_floor: InstantFloor,
	expired: &mut Vec<MultiVersionRow<TaggedKey>>,
) {
	if family.time(&row.bytes).is_some_and(|time| time < expiry_floor.instant()) {
		expired.push(row);
	}
}
