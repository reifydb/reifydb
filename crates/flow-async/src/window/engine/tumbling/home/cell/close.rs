// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::decode, pod::EncodedPodRow},
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::KeyspaceId,
	state::{
		operator_queue::OperatorQueueEntry,
		timer::{TimerKind, sweep_order},
	},
};
use reifydb_value::error::ValueError;

use crate::{
	operator::state::{cell_close::cell_close_key, seal::domain::SealDomain},
	window::{
		accumulator::{TailShare, WindowAccumulator},
		driver::store::WindowStore,
		engine::tumbling::{
			home::cell::{Cell, Cells, stored::StoredCell},
			stage::Stage,
		},
	},
};

impl<A: WindowAccumulator, St: Stage> Cells<A, St> {
	pub(crate) fn queue_due(&mut self, store: &mut dyn WindowStore) -> Result<(), ValueError> {
		let due = sweep_order(&take(&mut self.due));
		if due.is_empty() {
			return Ok(());
		}
		let rows: Vec<OperatorQueueEntry> =
			due.into_iter().map(|group| (cell_close_key(group), EncodedPodRow::new(&[]))).collect();
		store.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, rows)?;
		arm_cell_close(store)
	}

	pub(crate) fn close_scanned<C: SealDomain>(&mut self, store: &mut dyn WindowStore) -> Result<(), ValueError>
	where
		A: TailShare<C>,
	{
		let sealed_below = take(&mut self.sealed_below);
		let mut handled = Vec::new();
		let mut removes = Vec::new();
		for scanned in store.take_scanned_cells()? {
			for (key, row) in scanned.rows {
				let mut cell = decode::<StoredCell<A, St::Extra, St::Headers>>(&row)?.into_cell::<C>();
				fold_sealed_sections::<A, St>(&mut cell, &sealed_below);
				if is_spent::<A, St>(&mut cell, &sealed_below) {
					removes.push(key);
				}
			}
			handled.push(cell_close_key(scanned.group));
		}
		if !removes.is_empty() {
			store.state_remove(&removes)?;
		}
		if !handled.is_empty() {
			store.operator_queue_remove(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, &handled)?;
		}
		match store.operator_queue_first(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded)? {
			Some(_) => arm_cell_close(store),
			None => Ok(()),
		}
	}
}

pub(crate) fn fold_sealed_sections<A, St: Stage>(
	cell: &mut Cell<A, St::Extra, St::Headers>,
	sealed_below: &HashMap<OperatorId, u64>,
) {
	for section in take(&mut cell.sections) {
		if sealed_below.get(&section.member).is_none_or(|below| section.start >= *below) {
			cell.sections.push(section);
		} else {
			St::fold_sealed(&mut cell.headers, section.member, section.start, &section.slot.extra);
		}
	}
}

pub(crate) fn is_spent<A, St: Stage>(
	cell: &mut Cell<A, St::Extra, St::Headers>,
	sealed_below: &HashMap<OperatorId, u64>,
) -> bool {
	if !cell.sections.is_empty() {
		return false;
	}
	St::trim(&mut cell.headers, sealed_below);
	!St::lists_any(&cell.headers)
}

fn arm_cell_close(store: &mut dyn WindowStore) -> Result<(), ValueError> {
	let due = store.batch_time();
	store.arm_timer(due, TimerKind::CellClose, &EncodedKey::new(Vec::new()))
}
