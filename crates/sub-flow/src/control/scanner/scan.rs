// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroU64;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::flow::{CellsScanned, ForgetScanned, ScannedRows},
	interface::store::RowLimit,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_flow_async::operator::state::cell_close::{cell_keyspaces, scanned_cells};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	internal_err, internal_error,
	key::{
		any::TaggedKey,
		operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	state::timer::sweep_order,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::error::ValueError;

pub const FORGET_SCAN_ROWS: u64 = 4_096;
pub const CELL_SCAN_ROWS: u64 = 4_096;

pub(crate) fn scan_groups(
	operators: &OperatorStore,
	operator: OperatorId,
	groups: &[GroupId],
	rows: u64,
) -> Result<ForgetScanned, ValueError> {
	let Some(limit) = NonZeroU64::new(rows) else {
		return internal_err!("a forget scan of operator {} may read no rows", operator);
	};
	let stored = KeyspaceMask::of((0..=KeyspaceId::NODE_COUNTER.0).map(KeyspaceId));
	let ordered = sweep_order(groups);
	let page = operators.group_pages(operator, &ordered, RowLimit::new(limit), stored)?;
	let cut = match page.has_more {
		true => page.items.last().and_then(|(key, _)| key.group()),
		false => None,
	};
	Ok(ForgetScanned {
		operator,
		whole: ordered.into_iter().take_while(|group| Some(*group) != cut).collect(),
		rows: page.items,
	})
}

pub(crate) fn scan_rows(engine: &StandardEngine, keys: Vec<EncodedKey>) -> Result<ScannedRows, ValueError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	let tagged = keys
		.iter()
		.map(|key| TaggedKey::decode(key).ok_or_else(|| internal_error!("an expired view row key must decode")))
		.collect::<Result<Vec<TaggedKey>, ValueError>>()?;
	let (_, lease) = engine.acquire_current_snapshot_lease()?;
	let query = engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease)?;
	let found = query.get(&TransactionContext::system(engine.runtime_context().clone()), &tagged)?;
	Ok(keys.into_iter()
		.zip(found)
		.map(|(key, row)| (key, row.map(|row| row.into_multi_version_row().bytes)))
		.collect())
}

pub(crate) fn scan_cells(
	operators: &OperatorStore,
	operator: OperatorId,
	groups: &[GroupId],
	rows: u64,
) -> Result<CellsScanned, ValueError> {
	let Some(limit) = NonZeroU64::new(rows) else {
		return internal_err!("a cell scan of operator {} may read no rows", operator);
	};
	let ordered = sweep_order(groups);
	let page = operators.group_pages(operator, &ordered, RowLimit::new(limit), cell_keyspaces())?;
	let cut = match page.has_more {
		true => page.items.last().and_then(|(key, _)| key.group()),
		false => None,
	};
	let whole: Vec<GroupId> = ordered.into_iter().take_while(|group| Some(*group) != cut).collect();
	if whole.is_empty() && !groups.is_empty() {
		return internal_err!(
			"a cell scan of operator {} read {} rows and finished no pair, so its queue would never shrink",
			operator,
			rows
		);
	}
	Ok(CellsScanned {
		operator,
		cells: scanned_cells(&whole, page.items),
	})
}
