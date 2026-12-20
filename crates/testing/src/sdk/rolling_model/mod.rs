// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, btree_map},
	mem::take,
};

use reifydb_flow_async::operator::state::seal::coord::Coord;
use reifydb_value::value::row_number::RowNumber;

pub struct RollingRules<C: Coord> {
	pub size: C::Span,
	pub drop: C::Span,
	pub retract: C::Span,
}

struct RollingModelGroup<C, V> {
	newest: C,
	rows: BTreeMap<RowNumber, (C, V)>,
	leftovers: Vec<(C, V)>,
}

impl<C, V> RollingModelGroup<C, V> {
	fn is_empty(&self) -> bool {
		self.rows.is_empty() && self.leftovers.is_empty()
	}
}

pub enum RollingApplied<G, C, V> {
	Add(G, C, V),
	Remove(G, C, V),
	Cut(G, C),
}

enum RollingLeg<C, V> {
	Add(C, V),
	Remove,
}

pub struct RollingModel<G, C: Coord, V> {
	rules: RollingRules<C>,
	cutoff: Option<C>,
	groups: BTreeMap<G, RollingModelGroup<C, V>>,
	pending: Vec<(G, RowNumber, RollingLeg<C, V>)>,
}

impl<G: Ord + Clone, C: Coord, V: Clone> RollingModel<G, C, V> {
	pub fn new(rules: RollingRules<C>) -> Self {
		Self {
			rules,
			cutoff: None,
			groups: BTreeMap::new(),
			pending: Vec::new(),
		}
	}

	fn admits_at(rules: &RollingRules<C>, clock: Option<C>, newest: Option<C>, pane: C, retraction: bool) -> bool {
		let own = newest.and_then(|newest| newest.checked_sub_span(rules.size));
		let cutoff = match (clock, own) {
			(Some(clock), Some(own)) => Some(clock.max(own)),
			(clock, own) => clock.or(own),
		};
		if cutoff.is_some_and(|cutoff| pane <= cutoff) {
			return false;
		}
		let Some(newest) = newest else {
			return true;
		};
		let line = if retraction {
			rules.retract
		} else {
			rules.drop
		};
		pane >= newest.saturating_sub_span(line)
	}

	fn admits(&self, group: &G, pane: C, retraction: bool) -> bool {
		Self::admits_at(
			&self.rules,
			self.cutoff,
			self.groups.get(group).map(|state| state.newest),
			pane,
			retraction,
		)
	}

	pub fn insert(&mut self, group: G, row: RowNumber, pane: C, value: V) -> bool {
		if !self.admits(&group, pane, false) {
			return false;
		}
		self.pending.push((group, row, RollingLeg::Add(pane, value)));
		true
	}

	pub fn remove(&mut self, group: G, row: RowNumber, pane: C) {
		if self.admits(&group, pane, true) {
			self.pending.push((group, row, RollingLeg::Remove));
		}
	}

	pub fn update(&mut self, pre: (G, RowNumber, C), post: (G, RowNumber, C, V)) {
		let (pre_group, pre_row, pre_pane) = pre;
		let (post_group, post_row, post_pane, value) = post;
		if pre_group != post_group {
			self.remove(pre_group, pre_row, pre_pane);
			self.insert(post_group, post_row, post_pane, value);
			return;
		}
		if self.admits(&pre_group, pre_pane, true) && self.admits(&post_group, post_pane, false) {
			self.pending.push((pre_group, pre_row, RollingLeg::Remove));
			self.pending.push((post_group, post_row, RollingLeg::Add(post_pane, value)));
		}
	}

	pub fn step(&mut self) -> Vec<RollingApplied<G, C, V>> {
		let mut applied = Vec::new();
		let start: BTreeMap<G, C> =
			self.groups.iter().map(|(group, state)| (group.clone(), state.newest)).collect();
		let mut touched = BTreeSet::new();
		for (group, row, leg) in take(&mut self.pending) {
			let changed = match leg {
				RollingLeg::Add(pane, value) => {
					let state =
						self.groups.entry(group.clone()).or_insert_with(|| RollingModelGroup {
							newest: pane,
							rows: BTreeMap::new(),
							leftovers: Vec::new(),
						});
					if let Some(old) = state.rows.insert(row, (pane, value.clone())) {
						state.leftovers.push(old);
					}
					applied.push(RollingApplied::Add(group.clone(), pane, value));
					Some(pane)
				}
				RollingLeg::Remove => {
					let newest = start.get(&group).copied();
					match self
						.groups
						.get_mut(&group)
						.and_then(|state| state.rows.remove(&row).map(|held| (state, held)))
					{
						Some((_, (pane, value)))
							if Self::admits_at(
								&self.rules,
								self.cutoff,
								newest,
								pane,
								true,
							) =>
						{
							applied.push(RollingApplied::Remove(
								group.clone(),
								pane,
								value,
							));
							Some(pane)
						}
						Some((state, held)) => {
							state.leftovers.push(held);
							None
						}
						None => None,
					}
				}
			};
			if let Some(pane) = changed
				&& let Some(state) = self.groups.get_mut(&group)
			{
				state.newest = state.newest.max(pane);
				touched.insert(group);
			}
		}
		for group in touched {
			let own = self
				.groups
				.get(&group)
				.and_then(|state| state.newest.checked_sub_span(self.rules.size));
			let cutoff = match (self.cutoff, own) {
				(Some(clock), Some(own)) => Some(clock.max(own)),
				(clock, own) => clock.or(own),
			};
			self.evict(&group, cutoff, &mut applied);
		}
		applied
	}

	pub fn advance_cutoff(&mut self, cutoff: C) -> Vec<RollingApplied<G, C, V>> {
		let mut applied = Vec::new();
		self.cutoff = Some(self.cutoff.map_or(cutoff, |current| current.max(cutoff)));
		let groups: Vec<G> = self.groups.keys().cloned().collect();
		for group in groups {
			self.evict(&group, self.cutoff, &mut applied);
		}
		applied
	}

	fn evict(&mut self, group: &G, cutoff: Option<C>, applied: &mut Vec<RollingApplied<G, C, V>>) {
		let clock = self.cutoff;
		let Some(state) = self.groups.get_mut(group) else {
			return;
		};
		if let Some(cutoff) = cutoff {
			state.rows.retain(|_, (pane, _)| *pane > cutoff);
			state.leftovers.retain(|(pane, _)| *pane > cutoff);
			applied.push(RollingApplied::Cut(group.clone(), cutoff));
		}
		if state.is_empty() && clock.is_some_and(|clock| clock >= state.newest) {
			self.groups.remove(group);
		}
	}

	pub fn groups(&self) -> RollingGroups<'_, G, C, V> {
		RollingGroups {
			groups: self.groups.iter(),
		}
	}
}

pub struct RollingGroups<'model, G, C, V> {
	groups: btree_map::Iter<'model, G, RollingModelGroup<C, V>>,
}

impl<'model, G, C, V> Iterator for RollingGroups<'model, G, C, V> {
	type Item = (&'model G, Vec<(&'model C, &'model V)>);

	fn next(&mut self) -> Option<(&'model G, Vec<(&'model C, &'model V)>)> {
		let (group, state) = self.groups.find(|(_, state)| !state.is_empty())?;
		let held =
			state.rows.values().chain(state.leftovers.iter()).map(|(pane, value)| (pane, value)).collect();
		Some((group, held))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.groups.size_hint();
		(0, upper)
	}
}

#[cfg(test)]
mod tests;
