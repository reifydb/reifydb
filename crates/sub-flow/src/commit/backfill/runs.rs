// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	interface::change::{Change, Diff},
	internal_err, internal_error,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, system_columns::SystemColumn},
};
use smallvec::smallvec;

pub(crate) fn time_runs(change: Change, layout: &RowLayout) -> Result<Vec<Change>, ValueError> {
	let mut pieces = Vec::new();
	for diff in change.diffs {
		let Diff::Insert {
			post,
			origin,
		} = diff
		else {
			return internal_err!(
				"a snapshot change from {:?} holds a diff that is not an insert",
				change.origin
			);
		};
		if post.is_empty() {
			continue;
		}
		let layout = rows_layout(layout, &post)?;
		let updated_at = stamp_slot(&layout, SystemColumn::UpdatedAt).ok_or_else(|| {
			internal_error!("system column {} is missing", SystemColumn::UpdatedAt.name())
		})?;
		for (start, end) in equal_time_rows(&layout, &post) {
			let rows = post[start..end].to_vec();
			let Some(changed_at) = rows
				.iter()
				.map(|row| match row.value(updated_at) {
					Value::DateTime(at) => Ok(at),
					Value::None {
						..
					} => Ok(DateTime::default()),
					other => internal_err!("system column #updated_at holds {:?}", other),
				})
				.collect::<Result<Vec<_>, ValueError>>()?
				.into_iter()
				.max()
			else {
				return internal_err!(
					"a snapshot run from {:?} has no updated_at stamps",
					change.origin
				);
			};
			pieces.push(Change {
				origin: change.origin.clone(),
				diffs: smallvec![Diff::Insert {
					post: rows.into(),
					origin: origin.clone(),
				}],
				version: change.version,
				changed_at,
			});
		}
	}
	Ok(pieces)
}

fn stamp_slot(layout: &RowLayout, column: SystemColumn) -> Option<RowSlot> {
	layout.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
}

fn equal_time_rows(layout: &RowLayout, post: &[Row]) -> Vec<(usize, usize)> {
	let Some(time) = stamp_slot(layout, SystemColumn::Time) else {
		return vec![(0, post.len())];
	};
	let at = |row: usize| post[row].value(time);
	let mut runs = Vec::new();
	let mut start = 0;
	for row in 1..=post.len() {
		if row == post.len() || at(row) != at(start) {
			runs.push((start, row));
			start = row;
		}
	}
	runs
}
