// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{common::CommitVersion, interface::catalog::id::durability::Durability};
use reifydb_store_commit::RangeStop;
use reifydb_value::util::cowvec::CowVec;

use crate::store::{StandardMultiStore, multi::MultiVersionRangeCursor};

pub(crate) fn reread_persistent_absent_before_its_table(cursor: &mut MultiVersionRangeCursor) -> bool {
	if cursor.persistent_recheck_spent || cursor.persistent.stop() != Some(&RangeStop::AbsentTable) {
		return false;
	}
	cursor.persistent_recheck_spent = true;
	cursor.persistent.reopen();
	true
}

pub(crate) fn reads_persistent(store: &StandardMultiStore, table: EntryKind) -> bool {
	store.persistent.is_some() && table.durability() == Durability::Persistent
}

pub(crate) fn mark_unconfigured_exhausted(
	store: &StandardMultiStore,
	table: EntryKind,
	cursor: &mut MultiVersionRangeCursor,
) {
	if !reads_persistent(store, table) {
		cursor.persistent.finish();
	}
}

pub(crate) fn apply_forward_horizon(
	cursor: &mut MultiVersionRangeCursor,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
	persistent_configured: bool,
) {
	let horizon = forward_horizon(cursor);
	if let Some(h) = horizon {
		collected.retain(|k, _| k.as_slice() <= h.as_slice());
		rewind_over_advanced_forward(cursor, &h);
		if persistent_configured {
			rewind_finished_persistent(cursor, &h);
		}
	}
}

pub(crate) fn apply_reverse_horizon(
	cursor: &mut MultiVersionRangeCursor,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
	persistent_configured: bool,
) {
	let horizon = reverse_horizon(cursor);
	if let Some(h) = horizon {
		collected.retain(|k, _| k.as_slice() >= h.as_slice());
		rewind_over_advanced_reverse(cursor, &h);
		if persistent_configured {
			rewind_finished_persistent(cursor, &h);
		}
	}
}

fn rewind_finished_persistent(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	if cursor.persistent.is_exhausted() && !cursor.commit.is_exhausted() {
		cursor.persistent.resume(horizon.clone());
	}
}

fn forward_horizon(cursor: &MultiVersionRangeCursor) -> Option<EncodedKey> {
	let mut horizon: Option<EncodedKey> = None;
	for tier in [&cursor.commit, &cursor.persistent] {
		if tier.is_exhausted() {
			continue;
		}
		let last = match tier.last_key() {
			Some(k) => k.clone(),

			None => return None,
		};
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last.as_slice() < prev.as_slice() {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn reverse_horizon(cursor: &MultiVersionRangeCursor) -> Option<EncodedKey> {
	let mut horizon: Option<EncodedKey> = None;
	for tier in [&cursor.commit, &cursor.persistent] {
		if tier.is_exhausted() {
			continue;
		}
		let last = match tier.last_key() {
			Some(k) => k.clone(),
			None => return None,
		};
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last.as_slice() > prev.as_slice() {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn rewind_over_advanced_forward(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	for tier in [&mut cursor.commit, &mut cursor.persistent] {
		if let Some(last) = tier.last_key()
			&& last.as_slice() > horizon.as_slice()
		{
			tier.resume(horizon.clone());
		}
	}
}

fn rewind_over_advanced_reverse(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	for tier in [&mut cursor.commit, &mut cursor.persistent] {
		if let Some(last) = tier.last_key()
			&& last.as_slice() < horizon.as_slice()
		{
			tier.resume(horizon.clone());
		}
	}
}
