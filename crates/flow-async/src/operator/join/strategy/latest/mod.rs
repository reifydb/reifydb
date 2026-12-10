// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, slice::from_ref};

use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_core::{
	error::diagnostic::operation::join_pick_column_not_found, interface::change::Diff,
	key::operator::state::group::GroupId, row::JoinPick, sort::SortDirection,
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	util::hash::Hash128,
	value::{Value, datetime::TIME_COLUMN_NAME, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::hash::{
	JoinRows,
	decode::{columns_from_block, merge_runs},
};
use crate::operator::{
	host::HostContext,
	join::{Identity, operator::JoinOperator, rows::SideRows, store::Store},
	take::system_slot,
};

fn system_values(columns: &SideRows, column: SystemColumn) -> Option<Vec<Value>> {
	let slot = system_slot(columns.layout(), column)?;
	Some(columns.rows().iter().map(|row| row.value(slot)).collect())
}

fn instant_values(columns: &SideRows) -> Option<Vec<Value>> {
	let time = columns.times();
	let created: Vec<Value> = system_values(columns, SystemColumn::CreatedAt).unwrap_or_default();
	(0..columns.num_rows())
		.map(|idx| match time.get(idx).copied().flatten() {
			Some(at) => Some(Value::DateTime(at)),
			None => match created.get(idx) {
				Some(Value::DateTime(at)) => Some(Value::DateTime(*at)),
				Some(other) => panic!("join #created_at holds {other:?}, not a datetime"),
				None => None,
			},
		})
		.collect()
}

fn full_system_column(columns: &SideRows, name: &str) -> Option<Vec<Value>> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	let column = SystemColumn::ALL.into_iter().find(|column| &column.name()[1..] == bare)?;
	system_values(columns, column).filter(|values| !values.iter().any(|value| matches!(value, Value::None { .. })))
}

fn ordering_values(columns: &SideRows, pick_column: &Fragment) -> Result<Vec<Value>, ValueError> {
	let name = pick_column.text();
	if let Some(column) = columns.layout().user_columns().find(|column| column.name == name) {
		return Ok(columns.rows().iter().map(|row| row.value(column.slot)).collect());
	}
	if let Some(values) = full_system_column(columns, name) {
		return Ok(values);
	}
	if name == TIME_COLUMN_NAME {
		if let Some(values) = instant_values(columns) {
			return Ok(values);
		}
		return Ok(columns.row_numbers()?.iter().map(|number| Value::Uint64(number.value())).collect());
	}
	Err(error!(join_pick_column_not_found(pick_column.clone(), "the right side")))
}

fn prefers(ord: Ordering, direction: &SortDirection) -> bool {
	match direction {
		SortDirection::Asc => ord == Ordering::Less,
		SortDirection::Desc => ord == Ordering::Greater,
	}
}

pub(crate) fn winner_index(columns: &SideRows, pick: &JoinPick) -> Result<Option<usize>, ValueError> {
	let rows = columns.num_rows();
	if rows == 0 {
		return Ok(None);
	}
	let ordering: Vec<(Vec<Value>, SortDirection)> = pick
		.keys
		.iter()
		.map(|key| Ok((ordering_values(columns, &key.column)?, key.direction.clone())))
		.collect::<Result<_, ValueError>>()?;
	let tail = ordering.last().map(|(_, direction)| direction.clone()).unwrap_or(SortDirection::Desc);
	let sequences: Vec<u64> = system_values(columns, SystemColumn::Sequence)
		.unwrap_or_default()
		.into_iter()
		.map(|value| match value {
			Value::Uint64(sequence) => sequence,
			_ => 0,
		})
		.collect();
	let numbers: Vec<u64> = match sequences.len() == rows {
		true => sequences,
		false => columns.row_numbers()?.iter().map(|number| number.value()).collect(),
	};
	let mut winner: Option<usize> = None;
	for idx in 0..rows {
		if ordering.iter().any(|(values, _)| matches!(values[idx], Value::None { .. })) {
			continue;
		}
		let better = match winner {
			None => true,
			Some(best) => {
				let mut decided = None;
				for (values, direction) in &ordering {
					let ord = values[idx].cmp(&values[best]);
					if ord != Ordering::Equal {
						decided = Some(prefers(ord, direction));
						break;
					}
				}
				decided.unwrap_or_else(|| prefers(numbers[idx].cmp(&numbers[best]), &tail))
			}
		};
		if better {
			winner = Some(idx);
		}
	}
	Ok(winner)
}

fn read_slot(
	host: &mut dyn HostContext,
	right: &Store,
	group: GroupId,
) -> Result<Option<(RowNumber, EncodedBytes)>, ValueError> {
	let held = right.rows_for_group(host, group, None, 2)?;
	reifydb_assertions! {
		assert!(
			held.len() <= 1,
			"a latest join holds {} right rows under group {:?}, so the slot no longer names one winner and \
			 the loser is never freed",
			held.len(),
			group
		);
	}
	Ok(held.into_iter().next())
}

#[instrument(name = "flow::operator::join::latest::winning_right_row", level = "trace", skip_all)]
pub(crate) fn winning_right_row(
	host: &mut dyn HostContext,
	right: &Store,
	group: GroupId,
) -> Result<Option<(RowNumber, EncodedBytes, SideRows)>, ValueError> {
	let Some((number, content)) = read_slot(host, right, group)? else {
		return Ok(None);
	};
	let columns = columns_from_block(host, right, vec![(number, content.clone())])?;
	Ok(Some((number, content, columns)))
}

#[instrument(name = "flow::operator::join::latest::read_right_slot", level = "trace", skip_all)]
pub(crate) fn read_right_slot(
	host: &mut dyn HostContext,
	right: &Store,
	key_hash: &Hash128,
) -> Result<Option<SideRows>, ValueError> {
	Ok(winning_right_row(host, right, right.group_of(key_hash))?.map(|(_, _, columns)| columns))
}

pub(crate) struct SlotChange {
	old: Option<SideRows>,
	written: Option<(RowNumber, EncodedBytes)>,
}

#[instrument(name = "flow::operator::join::latest::store_right_rows", level = "trace", skip_all, fields(rows = indices.len()))]
pub(crate) fn write_right_rows(
	host: &mut dyn HostContext,
	right: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
	indices: &[usize],
	pick: &JoinPick,
) -> Result<SlotChange, ValueError> {
	if indices.is_empty() {
		return Ok(SlotChange {
			old: None,
			written: None,
		});
	}
	let group = right.group_of(key_hash);
	let held = read_slot(host, right, group)?;
	let old = held.clone().map(|held| columns_from_block(host, right, vec![held])).transpose()?;
	pick_and_write(host, right, group, held, old, rows, indices, pick)
}

#[allow(clippy::too_many_arguments)]
fn pick_and_write(
	host: &mut dyn HostContext,
	right: &Store,
	group: GroupId,
	held: Option<(RowNumber, EncodedBytes)>,
	old: Option<SideRows>,
	rows: &mut JoinRows,
	indices: &[usize],
	pick: &JoinPick,
) -> Result<SlotChange, ValueError> {
	let encoded = rows.encoded(host, right)?;
	let mut candidates: Vec<(RowNumber, EncodedBytes)> = Vec::with_capacity(indices.len() + 1);
	for &idx in indices {
		candidates.push((encoded.number(idx), encoded.row(idx).clone().into_bytes()));
	}
	let mut all = rows.stored_right_columns(indices)?;
	let mut held_at = None;
	if let (Some(held), Some(held_columns)) = (&held, &old)
		&& !candidates.iter().any(|(number, _)| *number == held.0)
	{
		held_at = Some(candidates.len());
		candidates.push(held.clone());
		all = merge_runs(vec![all, held_columns.clone()], right.side())?;
	}

	let Some(winner) = winner_index(&all, pick)? else {
		return Ok(SlotChange {
			old,
			written: None,
		});
	};
	let (number, content) = candidates[winner].clone();
	if let Some((previous, _)) = &held
		&& *previous != number
	{
		right.remove_row_in(host, group, from_ref(previous))?;
	}
	right.write_rows(host, vec![(group, number, EncodedPodRow::from(content.clone()))])?;
	Ok(SlotChange {
		old,
		written: (held_at != Some(winner)).then_some((number, content)),
	})
}

pub(crate) fn overwrite_right_slot(
	host: &mut dyn HostContext,
	right: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
	indices: &[usize],
	pick: &JoinPick,
) -> Result<(Option<SideRows>, Option<SideRows>), ValueError> {
	if indices.is_empty() {
		return Ok((read_right_slot(host, right, key_hash)?, None));
	}
	let change = write_right_rows(host, right, key_hash, rows, indices, pick)?;
	let new = match change.written {
		Some(winner) => Some(columns_from_block(host, right, vec![winner])?),
		None => change.old.clone(),
	};
	Ok((change.old, new))
}

#[instrument(name = "flow::operator::join::latest::replace_right_slot", level = "trace", skip_all, fields(rows = indices.len()))]
pub(crate) fn replace_right_slot(
	host: &mut dyn HostContext,
	right: &Store,
	key_hash: &Hash128,
	removed: &[RowNumber],
	rows: &mut JoinRows,
	indices: &[usize],
	pick: &JoinPick,
) -> Result<(Option<SideRows>, Option<SideRows>), ValueError> {
	let group = right.group_of(key_hash);
	let held = read_slot(host, right, group)?;
	let old = held.clone().map(|held| columns_from_block(host, right, vec![held])).transpose()?;
	let dropped = held.as_ref().map(|(number, _)| *number).filter(|number| removed.contains(number));
	let (kept, kept_columns) = match dropped {
		Some(_) => (None, None),
		None => (held, old.clone()),
	};
	let change = pick_and_write(host, right, group, kept, kept_columns, rows, indices, pick)?;
	if let Some(number) = dropped
		&& change.written.as_ref().is_none_or(|(winner, _)| *winner != number)
	{
		right.remove_row_in(host, group, from_ref(&number))?;
	}
	let new = match change.written {
		Some(winner) => Some(columns_from_block(host, right, vec![winner])?),
		None => change.old,
	};
	Ok((old, new))
}

#[instrument(name = "flow::operator::join::latest::remove_right_rows", level = "trace", skip_all)]
pub(crate) fn remove_right_rows(
	host: &mut dyn HostContext,
	right: &Store,
	key_hash: &Hash128,
	numbers: &[RowNumber],
) -> Result<(), ValueError> {
	let group = right.group_of(key_hash);
	let Some((held, _)) = read_slot(host, right, group)? else {
		return Ok(());
	};
	if numbers.contains(&held) {
		right.remove_row_in(host, group, from_ref(&held))?;
	}
	Ok(())
}

pub(crate) fn republish(
	host: &mut dyn HostContext,
	operator: &JoinOperator,
	pre: (&SideRows, Option<&SideRows>),
	post: (&SideRows, Option<&SideRows>),
	indices: &[usize],
) -> Result<Vec<Diff>, ValueError> {
	let withdrawn = operator.latest_columns(host, pre.0, indices, pre.1, Identity::Existing)?;
	let published = operator.latest_columns(host, post.0, indices, post.1, Identity::Mint)?;
	let mut out = Vec::new();
	if !withdrawn.existing.is_empty() && !published.existing.is_empty() {
		out.push(Diff::update(withdrawn.existing, published.existing));
	}
	if !published.fresh.is_empty() {
		out.push(Diff::insert(published.fresh));
	}
	Ok(out)
}

pub(crate) fn republish_slots(
	host: &mut dyn HostContext,
	operator: &JoinOperator,
	left: &SideRows,
	indices: &[usize],
	pre: (&SideRows, &[Option<usize>]),
	post: (&SideRows, &[Option<usize>]),
) -> Result<Vec<Diff>, ValueError> {
	let withdrawn = operator.latest_columns_slots(host, left, indices, pre.0, pre.1, Identity::Existing)?;
	let published = operator.latest_columns_slots(host, left, indices, post.0, post.1, Identity::Mint)?;
	let mut out = Vec::new();
	if !withdrawn.existing.is_empty() && !published.existing.is_empty() {
		out.push(Diff::update(withdrawn.existing, published.existing));
	}
	if !published.fresh.is_empty() {
		out.push(Diff::insert(published.fresh));
	}
	Ok(out)
}

#[cfg(test)]
mod tests;
