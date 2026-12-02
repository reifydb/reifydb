// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{diff_type::DiffType, row_number::RowNumber, system_columns::row_numbers},
};

use crate::interface::{
	change::Diff,
	consolidate::{
		keyed::{consolidate_keyed, is_canonical},
		merge::merge_adjacent,
		overlap::has_foldable_overlap,
	},
};
mod keyed;
mod merge;
mod overlap;

pub fn coalesce_diffs(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
	if has_foldable_overlap(&diffs)? {
		consolidate_keyed(diffs)
	} else {
		merge_adjacent(diffs)
	}
}

pub fn consolidate_diffs(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
	let diffs: Vec<Diff> = diffs.into_iter().filter(|diff| diff.row_count() > 0).collect();
	if diffs.is_empty() {
		return Ok(diffs);
	}
	if !all_row_keyed(diffs.iter())? {
		return merge_adjacent(diffs);
	}
	if is_canonical(&diffs)? {
		return Ok(diffs);
	}
	consolidate_keyed(diffs)
}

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

fn key_rows(diff: &Diff) -> Result<&[RowNumber], ValueError> {
	match diff {
		Diff::Insert {
			post,
			..
		} => row_numbers(post),
		Diff::Update {
			post,
			..
		} => {
			reifydb_assertions! {
				let pre = diff.pre().expect("an update diff always carries a pre batch");
				assert!(
					row_numbers(pre)? == row_numbers(post)?,
					"diff consolidation keys an update row by its post row number and pairs \
					 the pre row by index; a pre row carrying a different row number \
					 would retract a different row than the one this update claims to \
					 replace (pre={:?}, post={:?})",
					row_numbers(pre)?,
					row_numbers(post)?
				);
			}
			row_numbers(post)
		}
		Diff::Remove {
			pre,
			..
		} => row_numbers(pre),
	}
}

fn same_columns(a: &RecordBatch, b: &RecordBatch) -> bool {
	a.schema_ref().fields().iter().map(|field| field.name()).eq(b
		.schema_ref()
		.fields()
		.iter()
		.map(|field| field.name()))
}

fn all_row_keyed<'a>(mut diffs: impl Iterator<Item = &'a Diff>) -> Result<bool, ValueError> {
	diffs.try_fold(true, |keyed, diff| Ok(keyed && diff_is_row_keyed(diff)?))
}

fn diff_is_row_keyed(diff: &Diff) -> Result<bool, ValueError> {
	match diff {
		Diff::Insert {
			post,
			..
		} => batch_row_keyed(post),
		Diff::Update {
			pre,
			post,
			..
		} => Ok(batch_row_keyed(pre)? && batch_row_keyed(post)? && pre.num_rows() == post.num_rows()),
		Diff::Remove {
			pre,
			..
		} => batch_row_keyed(pre),
	}
}

fn batch_row_keyed(batch: &RecordBatch) -> Result<bool, ValueError> {
	Ok(batch.num_rows() > 0 && row_numbers(batch)?.len() == batch.num_rows())
}

#[cfg(test)]
mod tests;
