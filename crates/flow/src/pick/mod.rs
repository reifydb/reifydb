// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Ordering;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_model::{
	error::diagnostic::operation::{join_pick_column_not_found, join_pick_without_time},
	row::JoinPick,
	sort::{SortDirection, SortKey},
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{Value, system_columns::SystemColumn},
};

const RIGHT_SIDE: &str = "the right side";

struct PickKey {
	column: Fragment,
	slot: RowSlot,
	direction: SortDirection,
	system: bool,
}

pub struct BoundPick {
	keys: Vec<PickKey>,
	order: Option<RowSlot>,
}

fn system_named(name: &str) -> Option<SystemColumn> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL.into_iter().find(|column| &column.name()[1..] == bare)
}

fn system_slot(layout: &RowLayout, column: SystemColumn) -> Option<RowSlot> {
	layout.position(column.name()).map(|index| layout.columns()[index].slot)
}

fn refuse(column: &Fragment, right: &str) -> ValueError {
	match system_named(column.text()) {
		Some(SystemColumn::Time) => error!(join_pick_without_time(column.clone(), right)),
		_ => error!(join_pick_column_not_found(column.clone(), right)),
	}
}

fn prefers(ordering: Ordering, direction: &SortDirection) -> bool {
	match direction {
		SortDirection::Asc => ordering == Ordering::Less,
		SortDirection::Desc => ordering == Ordering::Greater,
	}
}

impl PickKey {
	fn bind(layout: &RowLayout, key: &SortKey, right: &str) -> Result<Self, ValueError> {
		let name = key.column.text();
		let user = layout.user_columns().find(|column| column.name == name).map(|column| column.slot);
		let system = || system_named(name).and_then(|column| system_slot(layout, column));
		let slot = user.or_else(system).ok_or_else(|| refuse(&key.column, right))?;
		Ok(Self {
			column: key.column.clone(),
			slot,
			direction: key.direction.clone(),
			system: user.is_none(),
		})
	}

	fn is_missing(&self, row: &Row) -> bool {
		matches!(row.value(self.slot), Value::None { .. })
	}
}

impl BoundPick {
	pub fn bind(layout: &RowLayout, pick: &JoinPick, right: &str) -> Result<Self, ValueError> {
		let keys = pick.keys.iter().map(|key| PickKey::bind(layout, key, right)).collect::<Result<_, _>>()?;
		let order = system_slot(layout, SystemColumn::Sequence)
			.or_else(|| system_slot(layout, SystemColumn::RowNumbers));
		Ok(Self {
			keys,
			order,
		})
	}

	pub fn winner(&self, rows: &[&Row]) -> Result<Option<usize>, ValueError> {
		for key in self.keys.iter().filter(|key| key.system) {
			if rows.iter().any(|row| key.is_missing(row)) {
				return Err(refuse(&key.column, RIGHT_SIDE));
			}
		}
		let mut winner: Option<usize> = None;
		for (index, row) in rows.iter().enumerate() {
			if self.keys.iter().any(|key| key.is_missing(row)) {
				continue;
			}
			if winner.is_none_or(|best| self.beats((index, row), (best, rows[best]))) {
				winner = Some(index);
			}
		}
		Ok(winner)
	}

	fn beats(&self, (index, row): (usize, &Row), (best, held): (usize, &Row)) -> bool {
		for key in &self.keys {
			let ordering = row.value(key.slot).cmp(&held.value(key.slot));
			if ordering != Ordering::Equal {
				return prefers(ordering, &key.direction);
			}
		}
		let tail = self.keys.last().map_or(SortDirection::Desc, |key| key.direction.clone());
		let ordering = self.place(index, row).cmp(&self.place(best, held));
		prefers(ordering, &tail)
	}

	fn place(&self, index: usize, row: &Row) -> u64 {
		match self.order.map(|slot| row.value(slot)) {
			Some(Value::Uint64(place)) => place,
			Some(_) => 0,
			None => index as u64,
		}
	}
}

#[cfg(test)]
mod tests;
