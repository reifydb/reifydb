// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_value::{
	error::ValueError,
	value::{diff_type::DiffType, row_number::RowNumber},
};

use crate::interface::{
	change::{ChangeOrigin, Diff},
	consolidate::{RowKey, all_row_keyed, diff_is_row_keyed, key_rows, kind_bit, kind_rank},
};
pub(crate) fn has_foldable_overlap(diffs: &[Diff], key: RowKey<'_>) -> Result<bool, ValueError> {
	let mut first_kind: Option<DiffType> = None;
	let mut mixed = false;
	let mut updates = 0usize;
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		if diff.kind() == DiffType::Update {
			updates += 1;
			if updates > 1 {
				break;
			}
		}
		match first_kind {
			None => first_kind = Some(diff.kind()),
			Some(kind) if kind != diff.kind() => {
				mixed = true;
				break;
			}
			Some(_) => {}
		}
	}
	if !mixed && updates < 2 && !any_update_repeats_a_row(diffs, key)? {
		return Ok(false);
	}
	if !all_row_keyed(diffs.iter().filter(|diff| diff.row_count() > 0), key)? {
		return Ok(false);
	}
	if !foldable_ranges_meet(diffs, key)? {
		return Ok(false);
	}
	let mut seen: HashMap<(Option<&ChangeOrigin>, RowNumber), u8> = HashMap::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let bit = kind_bit(diff.kind());
		let origin = diff.origin();
		for row in key_rows(diff, key)? {
			let mask = seen.entry((origin, row)).or_insert(0);
			if *mask & !bit != 0 || (*mask & bit != 0 && diff.kind() == DiffType::Update) {
				return Ok(true);
			}
			*mask |= bit;
		}
	}
	Ok(false)
}

fn any_update_repeats_a_row(diffs: &[Diff], key: RowKey<'_>) -> Result<bool, ValueError> {
	for diff in diffs {
		if diff.kind() == DiffType::Update
			&& diff.row_count() > 1
			&& diff_is_row_keyed(diff, key)?
			&& repeats_a_row(&key_rows(diff, key)?)
		{
			return Ok(true);
		}
	}
	Ok(false)
}

fn repeats_a_row(rows: &[RowNumber]) -> bool {
	let mut seen = HashSet::with_capacity(rows.len());
	!rows.iter().all(|row| seen.insert(*row))
}

type KindRanges<'a> = (Option<&'a ChangeOrigin>, [Option<(RowNumber, RowNumber)>; 3]);

fn foldable_ranges_meet(diffs: &[Diff], key: RowKey<'_>) -> Result<bool, ValueError> {
	let mut first: Option<KindRanges> = None;
	let mut rest: Vec<KindRanges> = Vec::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let origin = diff.origin();
		let rows = key_rows(diff, key)?;
		if diff.kind() == DiffType::Update && repeats_a_row(&rows) {
			return Ok(true);
		}
		let (_, ranges) = if first.as_ref().is_none_or(|(head, _)| *head == origin) {
			first.get_or_insert((origin, [None; 3]))
		} else if let Some(at) = rest.iter().position(|(known, _)| *known == origin) {
			&mut rest[at]
		} else {
			let at = rest.len();
			rest.push((origin, [None; 3]));
			&mut rest[at]
		};
		let Some((&lead, tail)) = rows.split_first() else {
			continue;
		};
		let (low, high) = tail.iter().fold((lead, lead), |(low, high), &row| (low.min(row), high.max(row)));
		let kind = kind_rank(diff.kind());
		let same_kind_folds = diff.kind() == DiffType::Update;
		let meets = ranges.iter().enumerate().any(|(other, known)| {
			(other != kind || same_kind_folds)
				&& known.is_some_and(|(known_low, known_high)| known_low <= high && low <= known_high)
		});
		if meets {
			return Ok(true);
		}
		ranges[kind] = Some(ranges[kind]
			.map_or((low, high), |(known_low, known_high)| (known_low.min(low), known_high.max(high))));
	}
	Ok(false)
}
