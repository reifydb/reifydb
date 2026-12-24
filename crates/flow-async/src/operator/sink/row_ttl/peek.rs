// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::keyspace::{
		operator_queue::OperatorQueueKey,
		row_ttl::{
			PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey, RowTtlTimerKey,
		},
	},
	state::typed::SuffixBytes,
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition},
};

use crate::{
	error::FlowAsyncError,
	operator::sink::row_ttl::{CUT_PAGE, batch::Batch},
};

const FIRST_PEEK: usize = 16;

pub(crate) struct DuePages {
	pub(crate) pages: usize,
	pub(crate) keys: Vec<EncodedKey>,
}

pub(crate) fn due_pages(
	store: &OperatorStore,
	operator: OperatorId,
	timer: &EncodedKey,
	line: DateTime,
	rows: usize,
) -> Result<DuePages, ValueError> {
	let partition = match timer.as_slice() {
		[] => None,
		bytes => {
			Some(RowTtlTimerKey::from_suffix_bytes(bytes).ok_or_else(|| undecodable("timer"))?.partition.0)
		}
	};
	let (id, from) = match &partition {
		Some(_) => (PartitionedRowTtlEntry::ID, Bound::Included(timer.as_slice())),
		None => (RowTtlEntry::ID, Bound::Unbounded),
	};
	let queue = store.operator_queue_snapshot(operator, id);
	let mut found = DuePages {
		pages: 0,
		keys: Vec::new(),
	};
	let mut in_page = 0;
	let mut seen = 0;
	let mut limit = FIRST_PEEK;
	'batches: loop {
		let entries = queue.peek(from, limit);
		for (key, payload) in &entries[seen..] {
			let (owner, bucket) = entry_of(&partition, key)?;
			if owner != partition || bucket > line {
				break 'batches;
			}
			let (due, _) = Batch::decode(payload, bucket)?.cut(line);
			in_page += due.len();
			found.keys.extend(due.into_iter().map(|(_, key)| key));
			if in_page >= CUT_PAGE {
				found.pages += 1;
				in_page = 0;
			}
			if found.keys.len() >= rows {
				break 'batches;
			}
		}
		if entries.len() < limit {
			break;
		}
		seen = entries.len();
		limit *= 2;
	}
	if in_page > 0 {
		found.pages += 1;
	}
	Ok(found)
}

fn entry_of(partition: &Option<Partition>, key: &EncodedKey) -> Result<(Option<Partition>, DateTime), ValueError> {
	match partition {
		Some(_) => PartitionedRowTtlEntryKey::from_suffix_bytes(key.as_slice())
			.map(|entry| (Some(entry.partition.0), entry.due.0)),
		None => RowTtlEntryKey::from_suffix_bytes(key.as_slice()).map(|entry| (None, entry.due.0)),
	}
	.ok_or_else(|| undecodable("entry"))
}

fn undecodable(what: &str) -> ValueError {
	ValueError::from(FlowAsyncError::Decode {
		state: "RowTtlQueue",
		cause: format!("a row ttl {what} key must decode"),
	})
}
