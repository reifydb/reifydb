// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	ops::Bound,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::actors::flow::CellsScanned;
use reifydb_flow_window::state::cell_close::{CELL_SCAN_PAIRS, cell_keyspaces, scanned_cells};
use reifydb_model::{
	actors::pending::Pending,
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::{
		keyspace::due::CellCloseKey,
		state::{KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange, range::node_prefix},
	},
	state::{
		timer::{ScannedCell, StateStore, sweep_order},
		typed::SuffixBytes,
	},
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::error::ValueError;

use crate::{
	operator::host::TxnHostContext,
	transaction::{FlowTransaction, operator_queue::OperatorQueueExtension},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CellScanRequest {
	pub operator: OperatorId,
	pub groups: Vec<GroupId>,
}

struct InFlight {
	operator: OperatorId,
	groups: BTreeSet<GroupId>,
}

#[derive(Default)]
pub struct CellScans {
	enabled: bool,
	waiting: BTreeSet<OperatorId>,
	in_flight: Option<InFlight>,
	scanned: Option<CellsScanned>,
}

impl CellScans {
	pub fn enable(&mut self, enabled: bool) {
		self.enabled = enabled;
	}

	pub fn admit(&mut self, operator: OperatorId) -> bool {
		if !self.enabled || self.scanned.as_ref().is_some_and(|scanned| scanned.operator == operator) {
			return true;
		}
		self.waiting.insert(operator);
		false
	}

	pub fn request(&mut self, store: &OperatorStore) -> Result<Option<CellScanRequest>, ValueError> {
		if self.in_flight.is_some() || self.scanned.is_some() {
			return Ok(None);
		}
		while let Some(operator) = self.waiting.pop_first() {
			let groups = store
				.operator_queue_snapshot(operator, KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE)
				.peek(Bound::Unbounded, CELL_SCAN_PAIRS)
				.iter()
				.map(|(key, _)| queued_pair(key))
				.collect::<Result<Vec<GroupId>, ValueError>>()?;
			if groups.is_empty() {
				continue;
			}
			self.in_flight = Some(InFlight {
				operator,
				groups: groups.iter().copied().collect(),
			});
			return Ok(Some(CellScanRequest {
				operator,
				groups,
			}));
		}
		Ok(None)
	}

	pub fn written(&mut self, pending: &Pending) {
		if let Some(in_flight) = &mut self.in_flight {
			let operator = in_flight.operator;
			in_flight.groups.retain(|group| !cell_written(pending, operator, *group));
		}
		if let Some(scanned) = &mut self.scanned {
			let operator = scanned.operator;
			scanned.cells.retain(|cell| !cell_written(pending, operator, cell.group));
		}
	}

	pub fn accept(&mut self, mut scanned: CellsScanned) {
		let Some(in_flight) = self.in_flight.take_if(|in_flight| in_flight.operator == scanned.operator) else {
			return;
		};
		scanned.cells.retain(|cell| in_flight.groups.contains(&cell.group));
		self.scanned = Some(scanned);
	}

	pub fn answered(&self) -> bool {
		self.scanned.is_some()
	}

	pub fn take<T: FlowTransaction>(
		&mut self,
		txn: &mut T,
		operator: OperatorId,
	) -> Result<Vec<ScannedCell>, ValueError> {
		if !self.enabled {
			return read_queued_cells(txn, operator);
		}
		let Some(mut scanned) = self.scanned.take_if(|scanned| scanned.operator == operator) else {
			return internal_err!("operator {} closes cells no scan has answered for", operator);
		};
		scanned.cells.retain(|cell| !cell_written(txn.pending(), operator, cell.group));
		Ok(scanned.cells)
	}
}

pub(crate) fn read_queued_cells<T: FlowTransaction>(
	txn: &mut T,
	operator: OperatorId,
) -> Result<Vec<ScannedCell>, ValueError> {
	let groups = txn
		.operator_queue_peek(operator, KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded, CELL_SCAN_PAIRS)
		.iter()
		.map(|(key, _)| queued_pair(key))
		.collect::<Result<Vec<GroupId>, ValueError>>()?;
	if groups.is_empty() {
		return Ok(Vec::new());
	}
	let swept =
		TxnHostContext::new(txn, operator).group_sweep(&sweep_order(&groups), usize::MAX, cell_keyspaces())?;
	if !swept.complete {
		return internal_err!(
			"an unbounded sweep of {} queued pairs of operator {} stopped short, so cells it missed would \
			 count as gone",
			groups.len(),
			operator
		);
	}
	Ok(scanned_cells(&groups, swept.rows))
}

pub(crate) fn queued_pair(key: &EncodedKey) -> Result<GroupId, ValueError> {
	let Some(suffix) = CellCloseKey::from_suffix_bytes(key.as_slice()) else {
		return internal_err!("a cell close queue key of {} bytes does not decode", key.len());
	};
	Ok(suffix.group.0)
}

fn cell_written(pending: &Pending, operator: OperatorId, group: GroupId) -> bool {
	let cells = cell_keyspaces();
	let prefix = EncodedKey::new(node_prefix(operator));
	let range = GroupStateRange::Group(group).for_operator(operator).encode();
	let mut writes = BTreeMap::new();
	pending.collect_range((range.start.as_ref(), range.end.as_ref()), &mut writes);
	writes.keys().any(|key| {
		key.as_slice()
			.strip_prefix(prefix.as_slice())
			.and_then(OperatorStateKey::decode_inner)
			.is_some_and(|(_, keyspace, _)| cells.holds(keyspace))
	})
}
