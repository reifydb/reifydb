// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Ordering;

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::GroupStateKey,
	metrics::scan::{record_dead_entries, record_memory_rows_read, record_page_request},
};
use reifydb_store_api::operator::{error::StoreOperatorError, store::merge::MergePage, types::Scan};

use crate::{persistent::Page, store::layers::StateLayers};

pub(crate) fn merge_page(
	layers: StateLayers<'_>,
	operator: OperatorId,
	ranges: &[EncodedKeyRange],
	after: Option<&EncodedKey>,
	size: usize,
	scan: Scan,
) -> Result<MergePage, StoreOperatorError> {
	let _settle = layers.read_guard();
	record_page_request();
	let buffered = layers.page(operator, ranges, after, size, scan);
	record_memory_rows_read(buffered.items.iter().filter(|(_, entry)| entry.is_some()).count() as u64);
	let buffered_last =
		buffered.items.last().filter(|_| buffered.items.len() >= size).map(|(key, _)| key.as_encoded().clone());
	let (stored, stored_last) = match layers.disk.filter(|_| !buffered.dropped) {
		Some(disk) => {
			record_page_request();
			let batch = disk.persistent.ranges_batch(operator, ranges, after, size as u64, scan)?;
			let last =
				batch.items.last().filter(|_| batch.has_more).map(|(key, _)| key.as_encoded().clone());
			(batch.items, last)
		}
		None => (Vec::new(), None),
	};
	let until = frontier(buffered_last.as_ref(), stored_last.as_ref(), scan);
	let (items, dead) = merged(buffered.items, stored, until.as_ref(), scan);
	record_dead_entries(dead);
	Ok(MergePage {
		items,
		until,
	})
}

fn ordered(left: &EncodedKey, right: &EncodedKey, scan: Scan) -> Ordering {
	match scan {
		Scan::Forward => left.cmp(right),
		Scan::Backward => right.cmp(left),
	}
}

fn frontier(buffered: Option<&EncodedKey>, stored: Option<&EncodedKey>, scan: Scan) -> Option<EncodedKey> {
	match (buffered, stored) {
		(None, None) => None,
		(Some(key), None) | (None, Some(key)) => Some(key.clone()),
		(Some(left), Some(right)) => match ordered(left, right, scan) {
			Ordering::Greater => Some(right.clone()),
			_ => Some(left.clone()),
		},
	}
}

fn merged(
	buffered: Vec<(GroupStateKey, Option<EncodedPodRow>)>,
	stored: Vec<(GroupStateKey, EncodedPodRow)>,
	until: Option<&EncodedKey>,
	scan: Scan,
) -> (Vec<(GroupStateKey, EncodedPodRow)>, u64) {
	let within = |key: &GroupStateKey| {
		until.is_none_or(|until| ordered(key.as_encoded(), until, scan) != Ordering::Greater)
	};
	let mut buffered = buffered.into_iter().peekable();
	let mut stored = stored.into_iter().peekable();
	let mut items = Vec::new();
	let mut dead = 0u64;
	loop {
		let take = match (
			buffered.peek().filter(|(key, _)| within(key)),
			stored.peek().filter(|(key, _)| within(key)),
		) {
			(None, None) => break,
			(Some(_), None) => Ordering::Less,
			(None, Some(_)) => Ordering::Greater,
			(Some((left, _)), Some((right, _))) => ordered(left.as_encoded(), right.as_encoded(), scan),
		};
		if take == Ordering::Greater {
			items.extend(stored.next());
			continue;
		}
		if take == Ordering::Equal {
			stored.next();
		}
		match buffered.next() {
			Some((key, Some(row))) => items.push((key, row)),
			Some((_, None)) => dead += 1,
			None => {}
		}
	}
	(items, dead)
}
