// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	value::{diff_type::DiffType, row_number::RowNumber, system_columns::row_numbers},
};

use crate::{
	interface::{
		change::{ChangeOrigin, Diff},
		consolidate::{key_rows, kind_bit, same_columns},
	},
	value::batch::select::gather,
};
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

pub(crate) fn is_canonical(diffs: &[Diff]) -> Result<bool, ValueError> {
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

pub(crate) fn consolidate_keyed(diffs: Vec<Diff>) -> Result<Vec<Diff>, ValueError> {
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
