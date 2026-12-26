// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::flow::OperatorId, key::operator::state::KeyspaceId, state::row_ttl::block::Block,
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::operator::sink::row_ttl::{CUT_PAGE, blocks::entry_key, source::KeySource};

const FIRST_PEEK: usize = 16;

pub(crate) struct DuePages {
	pub(crate) pages: usize,
	pub(crate) keys: Vec<EncodedKey>,
}

pub(crate) fn due_pages(
	store: &OperatorStore,
	operator: OperatorId,
	source: &KeySource,
	line: DateTime,
	rows: usize,
) -> Result<DuePages, ValueError> {
	let queue = store.operator_queue_snapshot(operator, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	let mut found = DuePages {
		pages: 0,
		keys: Vec::new(),
	};
	let mut in_page = 0;
	let mut seen = 0;
	let mut limit = FIRST_PEEK;
	'blocks: loop {
		let entries = queue.peek(Bound::Unbounded, limit);
		for (key, payload) in &entries[seen..] {
			let second = entry_key(key)?.due.0;
			if second > line {
				break 'blocks;
			}
			let (due, _) = Block::decode(second, payload)?.cut(line);
			in_page += due.len();
			found.keys.extend(due.iter().map(|row| source.key(row)));
			if in_page >= CUT_PAGE {
				found.pages += 1;
				in_page = 0;
			}
			if found.keys.len() >= rows {
				break 'blocks;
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
