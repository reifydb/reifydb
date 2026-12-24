// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet, hash_map::Entry};

use reifydb_codec::row::view::Row;
use reifydb_flow_window::{
	accumulator::{AccumulatorEvents, AccumulatorOp},
	coord::ByDateTime,
	engine::tumbling::TumblingBuckets,
	span::WindowSpan,
};
use reifydb_model::key::operator::state::group::GroupId;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime},
};
use tracing::instrument;

use super::{
	accumulator::{SlotContributions, WindowSlotKey},
	core::{Aggregation, SlotRow, slots::BoundInput},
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

pub(crate) fn distinct_row_runs<'r>(
	pre: (&BoundInput, &'r [Row]),
	post: (&BoundInput, &'r [Row]),
) -> Result<Vec<(&'r [Row], &'r [Row])>, ValueError> {
	let pre_numbers = pre.0.row_numbers(pre.1)?;
	let post_numbers = post.0.row_numbers(post.1)?;
	let mut runs = Vec::new();
	let mut seen = HashSet::new();
	let mut start = 0;
	for (at, (before, after)) in pre_numbers.iter().zip(&post_numbers).enumerate() {
		if seen.contains(before) || seen.contains(after) {
			runs.push((&pre.1[start..at], &post.1[start..at]));
			seen.clear();
			start = at;
		}
		seen.insert(*before);
		seen.insert(*after);
	}
	runs.push((&pre.1[start..], &post.1[start..]));
	Ok(runs)
}

#[instrument(name = "flow::operator::aggregation::route", level = "trace", skip_all, fields(rows = rows.len()))]
pub(crate) fn route_into_buckets<F>(
	core: &Aggregation,
	input: &BoundInput,
	rows: &[Row],
	is_add: bool,
	assign: F,
	routing: &mut Routing,
) -> Result<(), ValueError>
where
	F: Fn(usize) -> (WindowSpan<ByDateTime>, ByDateTime),
{
	if rows.is_empty() {
		return Ok(());
	}
	let groups = core.compute_groups(input, rows)?;
	let views = core.slot_views(input, rows)?;
	let row_numbers = input.row_numbers(rows)?;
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
