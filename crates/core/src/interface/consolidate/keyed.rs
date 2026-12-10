// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::row::view::Row;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{diff_type::DiffType, row_number::RowNumber},
};

use crate::interface::{
	change::{ChangeOrigin, Diff},
	consolidate::{RowKey, RowsShape, key_rows, kind_bit, number_iter, rows_shape, same_shape},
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

pub(crate) fn is_canonical(diffs: &[Diff], key: RowKey<'_>) -> Result<bool, ValueError> {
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
			let shares_shape = diffs[run_start..index]
				.iter()
				.any(|earlier| earlier.kind() == diff.kind() && same_shape(earlier, diff, key));
			if shares_shape {
				return Ok(false);
			}
		}
		if keys.is_none() && !keys_apart(&diffs[run_start..index], diff, key)? {
			keys = Some(seen_keys(&diffs[..index], key)?);
		}
		if let Some(keys) = keys.as_mut() {
			for row in key_numbers(diff, key)? {
				if !keys.insert((diff.origin(), row?)) {
					return Ok(false);
				}
			}
		}
	}
	Ok(true)
}

fn keys_apart(run: &[Diff], diff: &Diff, key: RowKey<'_>) -> Result<bool, ValueError> {
	let (span, ascending) = bounds(diff, key)?;
	if !ascending {
		return Ok(false);
	}
	let Some((low, high)) = span else {
		return Ok(true);
	};
	for earlier in run {
		if let (Some((known_low, known_high)), _) = bounds(earlier, key)?
			&& known_low <= high && low <= known_high
		{
			return Ok(false);
		}
	}
	Ok(true)
}

fn bounds(diff: &Diff, key: RowKey<'_>) -> Result<(Option<(RowNumber, RowNumber)>, bool), ValueError> {
	let mut first: Option<RowNumber> = None;
	let mut last: Option<RowNumber> = None;
	let mut ascending = true;
	for number in key_numbers(diff, key)? {
		let number = number?;
		if last.is_some_and(|previous| previous >= number) {
			ascending = false;
		}
		first.get_or_insert(number);
		last = Some(number);
	}
	Ok((first.zip(last), ascending))
}

fn seen_keys<'d>(
	diffs: &'d [Diff],
	key: RowKey<'_>,
) -> Result<HashSet<(Option<&'d ChangeOrigin>, RowNumber)>, ValueError> {
	let mut keys = HashSet::new();
	for diff in diffs {
		for row in key_numbers(diff, key)? {
			keys.insert((diff.origin(), row?));
		}
	}
	Ok(keys)
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn key_numbers<'a>(
	diff: &'a Diff,
	key: RowKey<'_>,
) -> Result<impl Iterator<Item = Result<RowNumber, ValueError>> + use<'a>, ValueError> {
	let layout = key(diff.origin());
	match diff {
		Diff::Insert {
			post,
			..
		} => number_iter(post, layout),
		Diff::Update {
			pre,
			post,
			..
		} => {
			reifydb_assertions! {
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
					number_iter(pre, layout).map(|numbers| numbers.flatten().collect::<Vec<_>>()).ok(),
					number_iter(post, layout).map(|numbers| numbers.flatten().collect::<Vec<_>>()).ok()
				);
			}
			number_iter(post, layout)
		}
		Diff::Remove {
			pre,
			..
		} => number_iter(pre, layout),
	}
}

pub(crate) fn consolidate_keyed(diffs: Vec<Diff>, key: RowKey<'_>) -> Result<Vec<Diff>, ValueError> {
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
		for (row, &number) in key_rows(diff, key)?.iter().enumerate() {
			let key = (origin, number);
			match diff.kind() {
				DiffType::Insert => apply_insert(&mut slots, &mut index, key, (source, row)),
				DiffType::Update => apply_update(&mut slots, &mut index, key, (source, row)),
				DiffType::Remove => apply_remove(&mut slots, &mut index, key, (source, row)),
			}
		}
	}

	let set_of = |side: fn(&Diff) -> Option<&Arc<[Row]>>| -> Vec<Option<usize>> {
		let mut known: Vec<RowsShape<'_>> = Vec::new();
		diffs.iter()
			.map(|diff| {
				side(diff).and_then(|rows| rows_shape(rows, key(diff.origin()))).map(
					|shape| match known.iter().position(|seen| *seen == shape) {
						Some(at) => at,
						None => {
							known.push(shape);
							known.len() - 1
						}
					},
				)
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
		let group = (
			origin,
			kind_bit(kind),
			pre.and_then(|(source, _)| pre_set[source]),
			post.and_then(|(source, _)| post_set[source]),
		);
		let at = *group_at.entry(group).or_insert_with(|| {
			group_keys.push(group);
			group_pre.push(Vec::new());
			group_post.push(Vec::new());
			group_keys.len() - 1
		});
		group_pre[at].extend(pre);
		group_post[at].extend(post);
	}

	let gathered = |side: fn(&Diff) -> Option<&Arc<[Row]>>, picks: &[(usize, usize)]| -> Vec<Row> {
		picks.iter()
			.map(|&(source, row)| {
				side(&diffs[source]).expect("a pick only names a diff that has this side")[row].clone()
			})
			.collect()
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
						post: gathered(Diff::post, &group_post[at]).into(),
						origin,
					},
					DiffType::Update => Diff::update_with_origin(
						gathered(Diff::pre, &group_pre[at]),
						gathered(Diff::post, &group_post[at]),
						origin,
					),
					DiffType::Remove => Diff::Remove {
						pre: gathered(Diff::pre, &group_pre[at]).into(),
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
