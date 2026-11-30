// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	mem,
};

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{diff_type::DiffType, row_number::RowNumber, system_columns::row_numbers},
};

use crate::{
	interface::change::{ChangeOrigin, Diff},
	value::batch::{concat, gather},
};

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

fn has_foldable_overlap(diffs: &[Diff]) -> Result<bool, ValueError> {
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
	if !mixed && updates < 2 && !any_update_repeats_a_row(diffs)? {
		return Ok(false);
	}
	if !all_row_keyed(diffs.iter().filter(|diff| diff.row_count() > 0))? {
		return Ok(false);
	}
	if !foldable_ranges_meet(diffs)? {
		return Ok(false);
	}
	let mut seen: HashMap<(Option<&ChangeOrigin>, RowNumber), u8> = HashMap::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let bit = kind_bit(diff.kind());
		let origin = diff.origin();
		for &row in key_rows(diff)? {
			let mask = seen.entry((origin, row)).or_insert(0);
			if *mask & !bit != 0 || (*mask & bit != 0 && diff.kind() == DiffType::Update) {
				return Ok(true);
			}
			*mask |= bit;
		}
	}
	Ok(false)
}

fn any_update_repeats_a_row(diffs: &[Diff]) -> Result<bool, ValueError> {
	for diff in diffs {
		if diff.kind() == DiffType::Update
			&& diff.row_count() > 1
			&& diff_is_row_keyed(diff)?
			&& repeats_a_row(key_rows(diff)?)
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

fn foldable_ranges_meet(diffs: &[Diff]) -> Result<bool, ValueError> {
	let mut first: Option<KindRanges> = None;
	let mut rest: Vec<KindRanges> = Vec::new();
	for diff in diffs {
		if diff.row_count() == 0 {
			continue;
		}
		let origin = diff.origin();
		let rows = key_rows(diff)?;
		if diff.kind() == DiffType::Update && repeats_a_row(rows) {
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

fn merge_adjacent(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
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

fn same_columns(a: &RecordBatch, b: &RecordBatch) -> bool {
	a.schema_ref().fields().iter().map(|field| field.name()).eq(b
		.schema_ref()
		.fields()
		.iter()
		.map(|field| field.name()))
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

#[derive(Clone, Copy)]
enum RowState {
	Inserted {
		post: (usize, usize),
	},
	Updated {
		pre: (usize, usize),
		post: (usize, usize),
	},
	Removed {
		pre: (usize, usize),
	},
}

type StateKey = (usize, RowNumber);

fn is_canonical(diffs: &[Diff]) -> Result<bool, ValueError> {
	let mut keys: Option<HashSet<(Option<&ChangeOrigin>, RowNumber)>> = None;
	let mut closed: Vec<Option<&ChangeOrigin>> = Vec::new();
	let mut run_start = 0;
	for (index, diff) in diffs.iter().enumerate() {
		if index > 0 {
			let last = &diffs[index - 1];
			if last.origin() != diff.origin() {
				if closed.contains(&diff.origin()) {
					return Ok(false);
				}
				closed.push(last.origin());
				run_start = index;
			} else if kind_bit(diff.kind()) < kind_bit(last.kind()) {
				return Ok(false);
			}
			let shares_columns = diffs[run_start..index].iter().any(|earlier| {
				earlier.kind() == diff.kind()
					&& earlier.pre().zip(diff.pre()).is_none_or(|(a, b)| same_columns(a, b))
					&& earlier.post().zip(diff.post()).is_none_or(|(a, b)| same_columns(a, b))
			});
			if shares_columns {
				return Ok(false);
			}
		}
		let rows = key_rows(diff)?;
		if keys.is_none() && !keys_apart(&diffs[run_start..index], rows)? {
			keys = Some(seen_keys(&diffs[..index])?);
		}
		if let Some(keys) = keys.as_mut() {
			for &row in rows {
				if !keys.insert((diff.origin(), row)) {
					return Ok(false);
				}
			}
		}
	}
	Ok(true)
}

fn keys_apart(run: &[Diff], rows: &[RowNumber]) -> Result<bool, ValueError> {
	if !rows.is_sorted_by(|a, b| a < b) {
		return Ok(false);
	}
	let (Some(&low), Some(&high)) = (rows.first(), rows.last()) else {
		return Ok(true);
	};
	for earlier in run {
		let known = unchecked_key_rows(earlier)?;
		if let (Some(&known_low), Some(&known_high)) = (known.first(), known.last())
			&& known_low <= high && low <= known_high
		{
			return Ok(false);
		}
	}
	Ok(true)
}

fn seen_keys(diffs: &[Diff]) -> Result<HashSet<(Option<&ChangeOrigin>, RowNumber)>, ValueError> {
	let mut keys = HashSet::new();
	for diff in diffs {
		for &row in unchecked_key_rows(diff)? {
			keys.insert((diff.origin(), row));
		}
	}
	Ok(keys)
}

fn unchecked_key_rows(diff: &Diff) -> Result<&[RowNumber], ValueError> {
	match diff {
		Diff::Insert {
			post,
			..
		}
		| Diff::Update {
			post,
			..
		} => row_numbers(post),
		Diff::Remove {
			pre,
			..
		} => row_numbers(pre),
	}
}

fn consolidate_keyed(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
	let diffs: Vec<Diff> = diffs.into_iter().filter(|diff| diff.row_count() > 0).collect();
	let mut origins: Vec<Option<&ChangeOrigin>> = Vec::new();
	let mut origin_of: Vec<usize> = Vec::with_capacity(diffs.len());
	let mut slots: Vec<Option<RowState>> = Vec::new();
	let mut index: HashMap<StateKey, usize> = HashMap::new();
	for (source, diff) in diffs.iter().enumerate() {
		let origin = match origins.iter().position(|&known| known == diff.origin()) {
			Some(origin) => origin,
			None => {
				origins.push(diff.origin());
				origins.len() - 1
			}
		};
		origin_of.push(origin);
		for (row, &number) in key_rows(diff)?.iter().enumerate() {
			let key = (origin, number);
			match diff.kind() {
				DiffType::Insert => apply_insert(&mut slots, &mut index, key, (source, row)),
				DiffType::Update => apply_update(&mut slots, &mut index, key, (source, row)),
				DiffType::Remove => apply_remove(&mut slots, &mut index, key, (source, row)),
			}
		}
	}

	let set_of = |side: fn(&Diff) -> Option<&RecordBatch>| -> Vec<Option<usize>> {
		let mut known: HashMap<Vec<&str>, usize> = HashMap::new();
		diffs.iter()
			.map(|diff| {
				side(diff).map(|batch| {
					let names = batch
						.schema_ref()
						.fields()
						.iter()
						.map(|field| field.name().as_str())
						.collect();
					let next = known.len();
					*known.entry(names).or_insert(next)
				})
			})
			.collect()
	};
	let pre_set = set_of(Diff::pre);
	let post_set = set_of(Diff::post);

	let mut origin_order: Vec<usize> = Vec::new();
	let mut group_keys: Vec<(usize, u8, Option<usize>, Option<usize>)> = Vec::new();
	let mut group_pre: Vec<Vec<(usize, usize)>> = Vec::new();
	let mut group_post: Vec<Vec<(usize, usize)>> = Vec::new();
	let mut group_at: HashMap<(usize, u8, Option<usize>, Option<usize>), usize> = HashMap::new();
	for state in slots.into_iter().flatten() {
		let (kind, pre, post) = match state {
			RowState::Inserted {
				post,
			} => (DiffType::Insert, None, Some(post)),
			RowState::Updated {
				pre,
				post,
			} => (DiffType::Update, Some(pre), Some(post)),
			RowState::Removed {
				pre,
			} => (DiffType::Remove, Some(pre), None),
		};
		let (source, _) = pre.or(post).expect("every surviving row has a pre or a post");
		let origin = origin_of[source];
		if !origin_order.contains(&origin) {
			origin_order.push(origin);
		}
		let key = (
			origin,
			kind_bit(kind),
			pre.and_then(|(source, _)| pre_set[source]),
			post.and_then(|(source, _)| post_set[source]),
		);
		let at = *group_at.entry(key).or_insert_with(|| {
			group_keys.push(key);
			group_pre.push(Vec::new());
			group_post.push(Vec::new());
			group_keys.len() - 1
		});
		group_pre[at].extend(pre);
		group_post[at].extend(post);
	}

	let gathered = |side: fn(&Diff) -> Option<&RecordBatch>,
	                picks: &[(usize, usize)]|
	 -> Result<RecordBatch, ValueError> {
		let mut local_of: Vec<Option<usize>> = vec![None; diffs.len()];
		let mut sources: Vec<&RecordBatch> = Vec::new();
		let mut local_picks: Vec<(usize, usize)> = Vec::with_capacity(picks.len());
		for &(source, row) in picks {
			let local = match local_of[source] {
				Some(local) => local,
				None => {
					sources.push(side(&diffs[source])
						.expect("a pick only names a diff that has this side"));
					local_of[source] = Some(sources.len() - 1);
					sources.len() - 1
				}
			};
			local_picks.push((local, row));
		}
		gather(&sources, &local_picks)
	};

	let mut result: Vec<Diff> = Vec::with_capacity(group_keys.len());
	for &origin in &origin_order {
		for kind in [DiffType::Remove, DiffType::Update, DiffType::Insert] {
			for (at, &(group_origin, bit, _, _)) in group_keys.iter().enumerate() {
				if group_origin != origin || bit != kind_bit(kind) {
					continue;
				}
				let origin = origins[origin].cloned();
				result.push(match kind {
					DiffType::Insert => Diff::Insert {
						post: gathered(Diff::post, &group_post[at])?,
						origin,
					},
					DiffType::Update => Diff::update_with_origin(
						gathered(Diff::pre, &group_pre[at])?,
						gathered(Diff::post, &group_post[at])?,
						origin,
					),
					DiffType::Remove => Diff::Remove {
						pre: gathered(Diff::pre, &group_pre[at])?,
						origin,
					},
				});
			}
		}
	}
	Ok(result)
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

fn apply_insert(
	slots: &mut Vec<Option<RowState>>,
	index: &mut HashMap<StateKey, usize>,
	key: StateKey,
	post: (usize, usize),
) {
	let next = match index.get(&key).and_then(|&at| slots[at]) {
		Some(RowState::Updated {
			pre,
			..
		}) => RowState::Updated {
			pre,
			post,
		},
		_ => RowState::Inserted {
			post,
		},
	};
	match index.get(&key) {
		Some(&at) if !matches!(slots[at], Some(RowState::Removed { .. })) => slots[at] = Some(next),
		_ => {
			index.insert(key, slots.len());
			slots.push(Some(next));
		}
	}
}

fn apply_update(
	slots: &mut Vec<Option<RowState>>,
	index: &mut HashMap<StateKey, usize>,
	key: StateKey,
	pick: (usize, usize),
) {
	let next = match index.get(&key).and_then(|&at| slots[at]) {
		None => RowState::Updated {
			pre: pick,
			post: pick,
		},
		Some(RowState::Inserted {
			..
		}) => RowState::Inserted {
			post: pick,
		},
		Some(RowState::Updated {
			pre,
			..
		})
		| Some(RowState::Removed {
			pre,
		}) => RowState::Updated {
			pre,
			post: pick,
		},
	};
	match index.get(&key) {
		Some(&at) => slots[at] = Some(next),
		None => {
			index.insert(key, slots.len());
			slots.push(Some(next));
		}
	}
}

fn apply_remove(
	slots: &mut Vec<Option<RowState>>,
	index: &mut HashMap<StateKey, usize>,
	key: StateKey,
	pre: (usize, usize),
) {
	match index.get(&key).map(|&at| (at, slots[at])) {
		None => {
			index.insert(key, slots.len());
			slots.push(Some(RowState::Removed {
				pre,
			}));
		}
		Some((
			at,
			Some(RowState::Inserted {
				..
			}),
		)) => {
			slots[at] = None;
			index.remove(&key);
		}
		Some((
			at,
			Some(RowState::Updated {
				pre: pre0,
				..
			}),
		)) => {
			slots[at] = Some(RowState::Removed {
				pre: pre0,
			});
		}
		Some((
			_,
			Some(RowState::Removed {
				..
			}),
		))
		| Some((_, None)) => {}
	}
}

#[cfg(test)]
mod tests;
