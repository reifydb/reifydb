// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet, hash_map::Entry};

use arrow_array::RecordBatch;
use reifydb_core::key::operator::state::group::GroupId;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime, system_columns::require_row_numbers},
};
use tracing::instrument;

use super::{
	accumulator::{SlotContributions, WindowSlotKey},
	core::{Aggregation, SlotRow},
};
use crate::window::{
	accumulator::{AccumulatorEvents, AccumulatorOp},
	coord::ByDateTime,
	engine::tumbling::TumblingBuckets,
	span::WindowSpan,
};

pub(crate) type EngineBuckets = TumblingBuckets<Hash128, ByDateTime, SlotContributions>;

pub(crate) type WindowGroups = HashMap<(Hash128, u64), GroupId>;

type WindowKey = (Hash128, WindowSpan<ByDateTime>);

struct RoutedWindow {
	key: WindowKey,
	events: AccumulatorEvents<SlotContributions>,
	latest: Option<ByDateTime>,
}

#[derive(Default)]
pub(crate) struct Routing {
	index: HashMap<WindowKey, usize>,
	windows: Vec<RoutedWindow>,
	group_values: HashMap<Hash128, Vec<Value>>,
}

pub(crate) struct Routed {
	pub buckets: EngineBuckets,
	pub group_values: HashMap<Hash128, Vec<Value>>,
	pub arrival: Vec<WindowKey>,
	pub window_max_coord: HashMap<WindowKey, ByDateTime>,
}

impl Routing {
	pub(crate) fn push(
		&mut self,
		hash: Hash128,
		gvals: &[Value],
		span: WindowSpan<ByDateTime>,
		op: AccumulatorOp,
		contribution: (WindowSlotKey, SlotRow),
		event_coord: ByDateTime,
	) {
		let key = (hash, span);
		let index = match self.index.entry(key) {
			Entry::Occupied(slot) => *slot.get(),
			Entry::Vacant(slot) => {
				self.group_values.entry(hash).or_insert_with(|| gvals.to_vec());
				self.windows.push(RoutedWindow {
					key,
					events: AccumulatorEvents::new(),
					latest: None,
				});
				*slot.insert(self.windows.len() - 1)
			}
		};
		let window = &mut self.windows[index];
		if op == AccumulatorOp::Add {
			window.latest = Some(ByDateTime(
				window.latest.map_or_else(DateTime::default, |latest| latest.0).max(event_coord.0),
			));
		}
		window.events.push(op, contribution);
	}

	pub(crate) fn finish(self) -> Routed {
		let mut routed = Routed {
			buckets: EngineBuckets::new(),
			group_values: self.group_values,
			arrival: Vec::with_capacity(self.windows.len()),
			window_max_coord: HashMap::with_capacity(self.windows.len()),
		};
		for window in self.windows {
			routed.arrival.push(window.key);
			if let Some(latest) = window.latest {
				routed.window_max_coord.insert(window.key, latest);
			}
			routed.buckets.insert(window.key, window.events);
		}
		routed
	}
}

pub(crate) fn intern_partition_groups(partitions: &[(Hash128, u64)]) -> WindowGroups {
	partitions.iter().map(|&(p, w)| ((p, w), GroupId::hashed(p))).collect()
}

pub(crate) fn group_of(groups: &WindowGroups, partition: Hash128, window_id: u64) -> GroupId {
	*groups.get(&(partition, window_id)).expect("every routed window is resolved before the engine runs")
}

pub(crate) fn slot_coord(event_coord: ByDateTime, row_number: u64) -> WindowSlotKey {
	WindowSlotKey::new(event_coord, row_number)
}

pub(crate) fn distinct_row_runs(
	pre: &RecordBatch,
	post: &RecordBatch,
) -> Result<Vec<(RecordBatch, RecordBatch)>, ValueError> {
	let pre_numbers = require_row_numbers(pre)?;
	let post_numbers = require_row_numbers(post)?;
	let mut runs = Vec::new();
	let mut seen = HashSet::new();
	let mut start = 0;
	for (at, (before, after)) in pre_numbers.iter().zip(post_numbers).enumerate() {
		if seen.contains(before) || seen.contains(after) {
			runs.push((pre.slice(start, at - start), post.slice(start, at - start)));
			seen.clear();
			start = at;
		}
		seen.insert(*before);
		seen.insert(*after);
	}
	runs.push((pre.slice(start, pre.num_rows() - start), post.slice(start, post.num_rows() - start)));
	Ok(runs)
}

#[instrument(name = "flow::operator::aggregation::route", level = "trace", skip_all, fields(rows = columns.num_rows()))]
pub(crate) fn route_into_buckets<F>(
	core: &Aggregation,
	columns: &RecordBatch,
	is_add: bool,
	assign: F,
	routing: &mut Routing,
) -> Result<(), ValueError>
where
	F: Fn(usize) -> (WindowSpan<ByDateTime>, ByDateTime),
{
	let row_count = columns.num_rows();
	if row_count == 0 {
		return Ok(());
	}
	let groups = core.compute_groups(columns)?;
	let slot_cols = core.evaluate_slot_inputs(columns)?;
	let views = core.slot_views(columns, &slot_cols)?;
	let row_numbers = require_row_numbers(columns)?;
	for (row_idx, (hash, gvals)) in groups.iter().enumerate() {
		let (span, event_coord) = assign(row_idx);
		let coord = slot_coord(event_coord, row_numbers[row_idx].0);
		let contribution = (coord, views.contribution(row_idx, event_coord.0));
		let op = if is_add {
			AccumulatorOp::Add
		} else {
			AccumulatorOp::Remove
		};
		routing.push(*hash, gvals, span, op, contribution, event_coord);
	}
	Ok(())
}

#[cfg(test)]
mod tests;
