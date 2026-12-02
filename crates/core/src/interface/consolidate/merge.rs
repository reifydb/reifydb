// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::RecordBatch;
use reifydb_value::error::ValueError;

use crate::{
	interface::{change::Diff, consolidate::same_columns},
	value::batch::combine::concat,
};
pub(crate) fn merge_adjacent(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
	let mut merged: Vec<Diff> = Vec::with_capacity(diffs.len());
	let mut run: Vec<Diff> = Vec::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let joins_run = run.last().is_some_and(|last: &Diff| {
			last.kind() == diff.kind()
				&& last.origin() == diff.origin()
				&& last.pre().zip(diff.pre()).is_none_or(|(a, b)| same_columns(a, b))
				&& last.post().zip(diff.post()).is_none_or(|(a, b)| same_columns(a, b))
		});
		if !joins_run && !run.is_empty() {
			merged.push(merge_run(mem::take(&mut run))?);
		}
		run.push(diff);
	}
	if !run.is_empty() {
		merged.push(merge_run(run)?);
	}
	Ok(merged)
}

fn merge_run(run: Vec<Diff>) -> Result<Diff, ValueError> {
	let mut run = run.into_iter();
	let lead = run.next().expect("merge_adjacent never closes an empty run");
	let rest: Vec<Diff> = run.collect();
	if rest.is_empty() {
		return Ok(lead);
	}
	let pres: Vec<RecordBatch> = lead.pre().into_iter().chain(rest.iter().filter_map(Diff::pre)).cloned().collect();
	let posts: Vec<RecordBatch> =
		lead.post().into_iter().chain(rest.iter().filter_map(Diff::post)).cloned().collect();
	Ok(match lead {
		Diff::Insert {
			origin,
			..
		} => Diff::Insert {
			post: concat(&posts)?,
			origin,
		},
		Diff::Update {
			origin,
			..
		} => Diff::update_with_origin(concat(&pres)?, concat(&posts)?, origin),
		Diff::Remove {
			origin,
			..
		} => Diff::Remove {
			pre: concat(&pres)?,
			origin,
		},
	})
}
