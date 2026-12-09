// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::RowLayout,
	shape::RowShape,
	view::{Row, RowSlot},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	reifydb_assertions,
	value::{Value, diff_type::DiffType, row_number::RowNumber, system_columns::SystemColumn},
};

use crate::{
	interface::{
		change::{ChangeOrigin, Diff},
		consolidate::{
			keyed::{consolidate_keyed, is_canonical},
			merge::merge_adjacent,
			overlap::has_foldable_overlap,
		},
	},
	internal_error,
};
mod keyed;
mod merge;
mod overlap;

pub fn coalesce_diffs(diffs: Vec<Diff>, key: RowKey<'_>) -> Result<Vec<Diff>, ValueError> {
	if has_foldable_overlap(&diffs, key)? {
		consolidate_keyed(diffs, key)
	} else {
		merge_adjacent(diffs, key)
	}
}

pub fn consolidate_diffs(diffs: Vec<Diff>, key: RowKey<'_>) -> Result<Vec<Diff>, ValueError> {
	let diffs: Vec<Diff> = diffs.into_iter().filter(|diff| diff.row_count() > 0).collect();
	if diffs.is_empty() {
		return Ok(diffs);
	}
	if !all_row_keyed(diffs.iter(), key)? {
		return merge_adjacent(diffs, key);
	}
	if is_canonical(&diffs, key)? {
		return Ok(diffs);
	}
	consolidate_keyed(diffs, key)
}

pub type RowKey<'a> = &'a dyn Fn(Option<&ChangeOrigin>) -> Option<&'a RowLayout>;

fn kind_rank(kind: DiffType) -> usize {
	match kind {
		DiffType::Insert => 0,
		DiffType::Update => 1,
		DiffType::Remove => 2,
	}
}

fn kind_bit(kind: DiffType) -> u8 {
	match kind {
		DiffType::Remove => 1,
		DiffType::Update => 2,
		DiffType::Insert => 4,
	}
}

fn key_rows(diff: &Diff, key: RowKey<'_>) -> Result<Vec<RowNumber>, ValueError> {
	let layout = key(diff.origin());
	match diff {
		Diff::Insert {
			post,
			..
		} => row_numbers(post, layout),
		Diff::Update {
			post,
			..
		} => {
			reifydb_assertions! {
				let pre = diff.pre().expect("an update diff always carries a pre side");
				assert!(
					match (number_iter(pre, layout), number_iter(post, layout)) {
						(Ok(pre), Ok(post)) => pre.map(Result::ok).eq(post.map(Result::ok)),
						(Err(_), Err(_)) => true,
						_ => false,
					},
					"diff consolidation keys an update row by its post row number and pairs \
					 the pre row by index; a pre row carrying a different row number \
					 would retract a different row than the one this update claims to \
					 replace (pre={:?}, post={:?})",
					row_numbers(pre, layout).ok(),
					row_numbers(post, layout).ok()
				);
			}
			row_numbers(post, layout)
		}
		Diff::Remove {
			pre,
			..
		} => row_numbers(pre, layout),
	}
}

pub(crate) fn row_numbers(rows: &[Row], layout: Option<&RowLayout>) -> Result<Vec<RowNumber>, ValueError> {
	let mut numbers = Vec::with_capacity(rows.len());
	for number in number_iter(rows, layout)? {
		numbers.push(number?);
	}
	Ok(numbers)
}

pub(crate) fn number_iter<'a>(
	rows: &'a [Row],
	layout: Option<&RowLayout>,
) -> Result<impl Iterator<Item = Result<RowNumber, ValueError>> + use<'a>, ValueError> {
	let column = layout.and_then(row_number_column);
	let take = match keyed(rows, column)? {
		true => rows.len(),
		false => 0,
	};
	Ok(rows[..take].iter().filter_map(move |row| row_number_of(row, column).transpose()))
}

fn keyed(rows: &[Row], column: Option<(usize, RowSlot)>) -> Result<bool, ValueError> {
	let Some((position, slot)) = column else {
		return Ok(rows.iter().all(|row| !row.bases().is_empty()));
	};
	let mut none_rows = 0usize;
	let mut other = false;
	for row in rows {
		match row_number_value(row, position, slot)? {
			Value::Uint64(_) => {}
			value if is_none(&value) => none_rows += 1,
			_ => other = true,
		}
	}
	if none_rows == rows.len() {
		return Ok(false);
	}
	if none_rows > 0 {
		return Err(ValueError(Box::new(Diagnostic {
			code: "INTERNAL_ERROR".to_string(),
			message: format!(
				"system column {} holds {} none rows",
				SystemColumn::RowNumbers.name(),
				none_rows
			),
			..Diagnostic::default()
		})));
	}
	Ok(!other)
}

fn row_number_of(row: &Row, column: Option<(usize, RowSlot)>) -> Result<Option<RowNumber>, ValueError> {
	let Some((position, slot)) = column else {
		return Ok((!row.bases().is_empty()).then(|| row.row_number(0)));
	};
	Ok(match row_number_value(row, position, slot)? {
		Value::Uint64(number) => Some(RowNumber(number)),
		_ => None,
	})
}

fn row_number_column(layout: &RowLayout) -> Option<(usize, RowSlot)> {
	layout.position(SystemColumn::RowNumbers.name()).map(|position| (position, layout.columns()[position].slot))
}

fn row_number_value(row: &Row, position: usize, slot: RowSlot) -> Result<Value, ValueError> {
	if !row.bases().is_empty() {
		return Ok(row.value(slot));
	}
	match row.overlay().get(position) {
		Some(value) => Ok(value.clone()),
		None => Err(internal_error!(
			"a row without a base holds {} overlay values, the row number sits at {}",
			row.overlay().len(),
			position
		)),
	}
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

#[derive(PartialEq)]
enum RowsShape<'a> {
	Based(&'a RowShape),
	Bare {
		width: usize,
		keyed: bool,
	},
}

fn rows_shape<'a>(rows: &'a [Row], layout: Option<&RowLayout>) -> Option<RowsShape<'a>> {
	rows.first().map(|row| match row.bases().first() {
		Some(base) => RowsShape::Based(base.shape()),
		None => RowsShape::Bare {
			width: row.overlay().len(),
			keyed: bare_side_keyed(rows, layout),
		},
	})
}

fn bare_side_keyed(rows: &[Row], layout: Option<&RowLayout>) -> bool {
	match layout.and_then(row_number_column) {
		Some((position, _)) => {
			rows.iter().any(|row| row.overlay().get(position).is_some_and(|value| !is_none(value)))
		}
		None => false,
	}
}

fn same_rows_shape(
	a: Option<&Arc<[Row]>>,
	a_layout: Option<&RowLayout>,
	b: Option<&Arc<[Row]>>,
	b_layout: Option<&RowLayout>,
) -> bool {
	match (a.and_then(|rows| rows_shape(rows, a_layout)), b.and_then(|rows| rows_shape(rows, b_layout))) {
		(Some(a), Some(b)) => a == b,
		_ => true,
	}
}

pub(crate) fn same_shape(a: &Diff, b: &Diff, key: RowKey<'_>) -> bool {
	let (a_layout, b_layout) = (key(a.origin()), key(b.origin()));
	same_rows_shape(a.pre(), a_layout, b.pre(), b_layout) && same_rows_shape(a.post(), a_layout, b.post(), b_layout)
}

fn all_row_keyed<'a>(mut diffs: impl Iterator<Item = &'a Diff>, key: RowKey<'_>) -> Result<bool, ValueError> {
	diffs.try_fold(true, |keyed, diff| Ok(keyed && diff_is_row_keyed(diff, key)?))
}

fn diff_is_row_keyed(diff: &Diff, key: RowKey<'_>) -> Result<bool, ValueError> {
	let layout = key(diff.origin());
	match diff {
		Diff::Insert {
			post,
			..
		} => rows_keyed(post, layout),
		Diff::Update {
			pre,
			post,
			..
		} => Ok(rows_keyed(pre, layout)? && rows_keyed(post, layout)? && pre.len() == post.len()),
		Diff::Remove {
			pre,
			..
		} => rows_keyed(pre, layout),
	}
}

fn rows_keyed(rows: &[Row], layout: Option<&RowLayout>) -> Result<bool, ValueError> {
	Ok(!rows.is_empty() && keyed(rows, layout.and_then(row_number_column))?)
}

#[cfg(test)]
mod tests;
