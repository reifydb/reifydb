// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_codec::row::view::Row;
use reifydb_value::error::ValueError;

use crate::interface::{
	change::Diff,
	consolidate::{RowKey, same_shape},
};
pub(crate) fn merge_adjacent(diffs: Vec<Diff>, key: RowKey<'_>) -> Result<Vec<Diff>, ValueError> {
	let mut merged: Vec<Diff> = Vec::with_capacity(diffs.len());
	let mut run: Vec<Diff> = Vec::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let joins_run = run.last().is_some_and(|last: &Diff| {
			last.kind() == diff.kind() && last.origin() == diff.origin() && same_shape(last, &diff, key)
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
	let pres: Vec<Row> = lead
		.pre()
		.into_iter()
		.chain(rest.iter().filter_map(Diff::pre))
		.flat_map(|rows| rows.iter().cloned())
		.collect();
	let posts: Vec<Row> = lead
		.post()
		.into_iter()
		.chain(rest.iter().filter_map(Diff::post))
		.flat_map(|rows| rows.iter().cloned())
		.collect();
	Ok(match lead {
		Diff::Insert {
			origin,
			..
		} => Diff::Insert {
			post: posts.into(),
			origin,
		},
		Diff::Update {
			origin,
			..
		} => Diff::update_with_origin(pres, posts, origin),
		Diff::Remove {
			origin,
			..
		} => Diff::Remove {
			pre: pres.into(),
			origin,
		},
	})
}
