// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{interface::change::Diff, key::operator::state::group::GroupId};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};

use crate::operator::{
	distinct::{
		operator::DistinctPlan,
		process::{Cell, Output, Side},
		state::{DistinctEntry, DistinctState, SerializedRow},
	},
	host::HostContext,
};

impl DistinctPlan {
	pub(crate) fn process_insert(
		&self,
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &HashMap<Hash128, GroupId>,
		columns: &Side,
		hashes: &[Hash128],
		output_layout: &RowLayout,
	) -> Result<Vec<Diff>, ValueError> {
		let row_count = columns.len();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		if state.layout.update_from_columns(&columns.columns()) {
			state.layout_changed = true;
		}
		let row_numbers = columns.row_numbers()?;
		let mut encoded: Vec<Option<SerializedRow>> =
			columns.encode(&state.layout, &row_numbers)?.into_iter().map(Some).collect();

		let mut order: Vec<usize> = (0..row_count).collect();
		order.sort_by(|&a, &b| row_numbers[b].cmp(&row_numbers[a]));

		let mut new_entries: Vec<(usize, Hash128)> = Vec::new();
		let mut swap_pairs: Vec<(SerializedRow, usize, Hash128)> = Vec::new();

		for &row_idx in &order {
			let hash = hashes[row_idx];
			let row_number = row_numbers[row_idx];
			let new_serialized = encoded[row_idx].take().unwrap();

			if let Some(entry) = state.entries.get_mut(&hash) {
				let prev_rn = entry.rows.keys().next_back().copied().unwrap();
				let displaced = if row_number > prev_rn {
					entry.rows.get(&prev_rn).cloned()
				} else {
					None
				};
				entry.rows.insert(row_number, new_serialized);
				state.dirty.insert((hash, row_number));
				if let Some(prev) = displaced {
					swap_pairs.push((prev, row_idx, hash));
				}
			} else {
				let mut rows = BTreeMap::new();
				rows.insert(row_number, new_serialized);
				state.entries.insert(
					hash,
					DistinctEntry {
						rows,
					},
				);
				state.dirty.insert((hash, row_number));
				new_entries.push((row_idx, hash));
			}
		}

		new_entries.sort_by_key(|&(i, _)| row_numbers[i]);
		swap_pairs.sort_by_key(|&(_, i, _)| row_numbers[i]);

		let mut output = Output::new(columns, columns, output_layout);
		let mut republished: Vec<(usize, RowNumber)> = Vec::new();
		if !new_entries.is_empty() {
			let group_ids: Vec<GroupId> = new_entries.iter().map(|&(_, hash)| groups[&hash]).collect();
			let stable_rns = Self::stable_row_numbers(host, state, &group_ids)?;
			for (&(row_idx, _), (stable_rn, is_new)) in new_entries.iter().zip(stable_rns) {
				if is_new {
					output.insert(stable_rn, Cell::Post(row_idx));
				} else {
					republished.push((row_idx, stable_rn));
				}
			}
		}
		for (row_idx, stable_rn) in republished {
			output.update(stable_rn, Cell::Post(row_idx), Cell::Post(row_idx));
		}

		if !swap_pairs.is_empty() {
			let group_ids: Vec<GroupId> = swap_pairs.iter().map(|&(_, _, hash)| groups[&hash]).collect();
			let stable_rns = Self::stable_row_numbers(host, state, &group_ids)?;
			for ((old_serialized, new_idx, _), (stable_rn, _)) in swap_pairs.into_iter().zip(stable_rns) {
				output.update(stable_rn, Cell::Stored(old_serialized), Cell::Post(new_idx));
			}
		}

		Ok(output.finish(&state.layout))
	}

	pub(crate) fn process_update(
		&self,
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &HashMap<Hash128, GroupId>,
		pre_columns: &Side,
		post_columns: &Side,
		(pre_hashes, post_hashes): (&[Hash128], &[Hash128]),
		output_layout: &RowLayout,
	) -> Result<Vec<Diff>, ValueError> {
		let row_count = post_columns.len();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		if state.layout.update_from_columns(&post_columns.columns()) {
			state.layout_changed = true;
		}
		let post_row_numbers = post_columns.row_numbers()?;
		let mut encoded: Vec<Option<SerializedRow>> =
			post_columns.encode(&state.layout, &post_row_numbers)?.into_iter().map(Some).collect();

		let mut output = Output::new(pre_columns, post_columns, output_layout);
		let mut dropped = 0u64;

		for row_idx in 0..row_count {
			let pre_hash = pre_hashes[row_idx];
			let post_hash = post_hashes[row_idx];
			let row_number = post_row_numbers[row_idx];

			if pre_hash == post_hash {
				let new_serialized = encoded[row_idx].take().unwrap();
				let visible = if let Some(entry) = state.entries.get_mut(&pre_hash) {
					let visible_rn = entry.rows.keys().next_back().copied();
					entry.rows.insert(row_number, new_serialized);
					state.dirty.insert((pre_hash, row_number));
					visible_rn == Some(row_number)
				} else {
					dropped += 1;
					false
				};
				if visible {
					let (stable_rn, _) =
						Self::stable_row_numbers(host, state, &[groups[&pre_hash]])?
							.into_iter()
							.next()
							.unwrap();
					output.update(stable_rn, Cell::Pre(row_idx), Cell::Post(row_idx));
				}
				continue;
			}

			let pre_mutation: Option<(bool, Option<SerializedRow>)> = {
				if let Some(entry) = state.entries.get_mut(&pre_hash) {
					let prev_rn = entry.rows.keys().next_back().copied().unwrap();
					let removed = entry.rows.remove(&row_number).is_some();
					if removed {
						state.dirty.insert((pre_hash, row_number));
						if entry.rows.is_empty() {
							Some((true, None))
						} else {
							let new_rn = entry.rows.keys().next_back().copied().unwrap();
							if new_rn != prev_rn {
								let new_visible =
									entry.rows.get(&new_rn).cloned().unwrap();
								Some((false, Some(new_visible)))
							} else {
								None
							}
						}
					} else {
						None
					}
				} else {
					dropped += 1;
					None
				}
			};

			if state.entries.get(&pre_hash).map(|e| e.rows.is_empty()).unwrap_or(false) {
				state.entries.swap_remove(&pre_hash);
			}

			let new_serialized = encoded[row_idx].take().unwrap();
			let post_mutation: (bool, Option<SerializedRow>) =
				if let Some(entry) = state.entries.get_mut(&post_hash) {
					let prev_rn = entry.rows.keys().next_back().copied().unwrap();
					let displaced = if row_number > prev_rn {
						entry.rows.get(&prev_rn).cloned()
					} else {
						None
					};
					entry.rows.insert(row_number, new_serialized);
					(false, displaced)
				} else {
					let mut rows = BTreeMap::new();
					rows.insert(row_number, new_serialized);
					state.entries.insert(
						post_hash,
						DistinctEntry {
							rows,
						},
					);
					(true, None)
				};
			state.dirty.insert((post_hash, row_number));

			if let Some((pre_is_empty, pre_new_visible_opt)) = pre_mutation {
				let (stable_rn, _) = Self::stable_row_numbers(host, state, &[groups[&pre_hash]])?
					.into_iter()
					.next()
					.unwrap();
				if pre_is_empty {
					state.withdrawn.insert(groups[&pre_hash]);
					output.remove(stable_rn, Cell::Pre(row_idx));
				} else if let Some(new_visible) = pre_new_visible_opt {
					output.update(stable_rn, Cell::Pre(row_idx), Cell::Stored(new_visible));
				}
			}

			let (post_is_new, post_displaced_opt) = post_mutation;
			if post_is_new || post_displaced_opt.is_some() {
				let (stable_rn, minted) = Self::stable_row_numbers(host, state, &[groups[&post_hash]])?
					.into_iter()
					.next()
					.unwrap();
				match post_displaced_opt {
					Some(old_visible) => {
						output.update(stable_rn, Cell::Stored(old_visible), Cell::Post(row_idx))
					}
					None if minted => output.insert(stable_rn, Cell::Post(row_idx)),
					None => output.update(stable_rn, Cell::Post(row_idx), Cell::Post(row_idx)),
				}
			}
		}

		self.dropped.note(dropped);
		Ok(output.finish(&state.layout))
	}

	pub(crate) fn process_remove(
		&self,
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &HashMap<Hash128, GroupId>,
		columns: &Side,
		hashes: &[Hash128],
		output_layout: &RowLayout,
	) -> Result<Vec<Diff>, ValueError> {
		let row_count = columns.len();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		let row_numbers = columns.row_numbers()?;

		let mut mutations: Vec<(usize, Hash128, Option<Option<SerializedRow>>)> = Vec::new();
		let mut empty_hashes: Vec<Hash128> = Vec::new();
		let mut dropped = 0u64;

		for (row_idx, &hash) in hashes.iter().enumerate() {
			let row_number = row_numbers[row_idx];

			let Some(entry) = state.entries.get_mut(&hash) else {
				dropped += 1;
				continue;
			};

			let prev_rn = entry.rows.keys().next_back().copied().unwrap();
			let removed = entry.rows.remove(&row_number).is_some();
			if !removed {
				continue;
			}
			state.dirty.insert((hash, row_number));

			if entry.rows.is_empty() {
				empty_hashes.push(hash);
				mutations.push((row_idx, hash, Some(None)));
				continue;
			}

			let new_rn = entry.rows.keys().next_back().copied().unwrap();
			if new_rn != prev_rn {
				let new_visible = entry.rows.get(&new_rn).cloned().unwrap();
				mutations.push((row_idx, hash, Some(Some(new_visible))));
			} else {
				mutations.push((row_idx, hash, None));
			}
		}

		for hash in empty_hashes {
			state.entries.swap_remove(&hash);
		}

		let active: Vec<(usize, Hash128, Option<SerializedRow>)> = mutations
			.into_iter()
			.filter_map(|(row_idx, hash, mutation)| {
				mutation.map(|new_visible_opt| (row_idx, hash, new_visible_opt))
			})
			.collect();
		let mut output = Output::new(columns, columns, output_layout);
		if !active.is_empty() {
			let group_ids: Vec<GroupId> = active.iter().map(|&(_, hash, _)| groups[&hash]).collect();
			let stable_rns = Self::stable_row_numbers(host, state, &group_ids)?;
			for ((row_idx, hash, new_visible_opt), (stable_rn, _)) in active.into_iter().zip(stable_rns) {
				match new_visible_opt {
					None => {
						state.withdrawn.insert(groups[&hash]);
						output.remove(stable_rn, Cell::Pre(row_idx));
					}
					Some(new_visible) => {
						output.update(stable_rn, Cell::Pre(row_idx), Cell::Stored(new_visible))
					}
				}
			}
		}

		self.dropped.note(dropped);
		Ok(output.finish(&state.layout))
	}
}
