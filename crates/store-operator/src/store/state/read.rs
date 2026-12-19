// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::{Ordering, Reverse},
	collections::HashMap,
	ops::Bound,
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, store::RowLimit},
	key::{
		bound::TaggedKeyBoundRange,
		operator::{
			keyspace::dispatch,
			state::{
				GroupStateKey, KeyspaceId,
				group::GroupId,
				mask::KeyspaceMask,
				range::{
					group_inner_range, group_inner_range_split, inner_range,
					keyspace_inner_range_split,
				},
			},
		},
	},
	metrics::scan::{record_dead_entries, record_page_request},
};
use tracing::{Span, field::Empty, instrument, warn};

use crate::{
	error::StoreOperatorError,
	operator_queue::map::OperatorQueue,
	persistent::{Enumerate, Fetch, Measure, Persistent},
	range::RangeSink,
	store::{
		StandardOperatorStore,
		pager::{
			ExhaustedPager, PageSource,
			group_cursor::GroupCursorPager,
			keyspace::{GroupKeyspacePager, PlanScan, keyspaces_of},
			persistent::PersistentPager,
		},
		state::{
			PresenceProbe, STATE_LAST_PAGE, StateLastIter, buffered_rows, last::GroupBuffer,
			operator_queue_target,
		},
	},
	types::{BufferedRange, BufferedState, OperatorBatch, Scan},
};

impl StandardOperatorStore {
	pub fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		self.resident.operator_queues().snapshot(operator, queue)
	}

	pub fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		self.resident.operator_queues().has_wheel(operator)
	}

	#[instrument(name = "store::operator::state_exists", level = "trace", skip(self, probes), fields(probe_count = probes.len()))]
	pub fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError> {
		let mut existed: Vec<bool> = Vec::with_capacity(probes.len());
		let mut residual: HashMap<OperatorId, (Vec<usize>, Vec<&GroupStateKey>)> = HashMap::new();
		for (index, (operator, key)) in probes.iter().enumerate() {
			if let Some((queue, suffix)) = operator_queue_target(key) {
				existed.push(self.resident.operator_queues().contains(*operator, queue, suffix));
				continue;
			}
			match self.resolve_presence(*operator, key.as_encoded()) {
				PresenceProbe::Known(exists) => existed.push(exists),
				PresenceProbe::Persistent => {
					existed.push(false);
					let (indexes, keys) = residual.entry(*operator).or_default();
					indexes.push(index);
					keys.push(key);
				}
			}
		}
		if self.persistent.is_absent() {
			return Ok(existed);
		}
		for (operator, (indexes, keys)) in residual {
			for (index, exists) in indexes.into_iter().zip(self.persistent.state_exists(operator, &keys)?) {
				existed[index] = exists;
			}
		}
		Ok(existed)
	}

	fn resolve_presence(&self, operator: OperatorId, key: &EncodedKey) -> PresenceProbe {
		match self.resident.lookup_state(operator, key) {
			BufferedState::Row(_) => return PresenceProbe::Known(true),
			BufferedState::Tombstone | BufferedState::Dropped => return PresenceProbe::Known(false),
			BufferedState::Absent => {}
		}
		if self.persistent.is_absent() {
			return PresenceProbe::Known(false);
		}
		if let Some(authoritative) = self.range.lookup(operator, key) {
			return PresenceProbe::Known(authoritative.is_some());
		}
		if self.resident.never_persisted(operator, key) {
			return PresenceProbe::Known(false);
		}
		PresenceProbe::Persistent
	}

	#[instrument(name = "store::operator::state_get", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		let mut sorted: Vec<(&GroupStateKey, usize)> = keys.iter().zip(0..).collect();
		sorted.sort_unstable();
		let unique: Vec<&GroupStateKey> =
			sorted.chunk_by(|left, right| left.0 == right.0).map(|run| run[0].0).collect();
		let encoded: Vec<&EncodedKey> = unique.iter().map(|key| key.as_encoded()).collect();

		let mut found: Vec<Option<EncodedPodRow>> = Vec::with_capacity(unique.len());
		let mut misses: Vec<usize> = Vec::new();
		for (index, state) in self.resident.lookup_states(operator, &encoded).into_iter().enumerate() {
			match state {
				BufferedState::Row(row) => found.push(Some(row)),
				BufferedState::Tombstone | BufferedState::Dropped => found.push(None),
				BufferedState::Absent => {
					found.push(None);
					misses.push(index);
				}
			}
		}

		if !misses.is_empty() && !self.persistent.is_absent() {
			let missed: Vec<&EncodedKey> = misses.iter().map(|index| encoded[*index]).collect();
			let ranged = self.range.lookup_run(operator, &missed);
			let mut fetch_index: Vec<usize> = Vec::new();
			let mut fetch: Vec<&GroupStateKey> = Vec::new();
			for (index, authoritative) in misses.into_iter().zip(ranged) {
				if let Some(authoritative) = authoritative {
					found[index] = authoritative;
					continue;
				}
				if self.resident.never_persisted(operator, encoded[index]) {
					continue;
				}
				fetch_index.push(index);
				fetch.push(unique[index]);
			}
			if !fetch.is_empty() {
				for (index, row) in
					fetch_index.into_iter().zip(self.persistent.get(operator, &fetch)?)
				{
					found[index] = row;
				}
			}
		}

		let mut answers: Vec<Option<EncodedPodRow>> = vec![None; keys.len()];
		for (run, row) in sorted.chunk_by(|left, right| left.0 == right.0).zip(found) {
			if let Some(((_, last), rest)) = run.split_last() {
				for (_, index) in rest {
					answers[*index] = row.clone();
				}
				answers[*last] = row;
			}
		}
		Ok(answers)
	}

	#[cfg(reifydb_assertions)]
	pub(crate) fn durable_get(
		&self,
		operator: OperatorId,
		key: &EncodedKey,
	) -> Result<Option<EncodedPodRow>, StoreOperatorError> {
		Ok(self.persistent.get(operator, &[GroupStateKey::bound_unchecked(key.clone())])?.pop().flatten())
	}

	#[instrument(name = "store::operator::group_pages", level = "trace", skip(self, groups), fields(operator = operator.0, group_count = groups.len(), rows = rows.rows()))]
	pub fn group_pages(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		let limit = usize::try_from(rows.rows()).unwrap_or(usize::MAX);
		let target = limit.saturating_add(1);
		let mut ordered: Vec<GroupId> = groups.to_vec();
		ordered.sort_by_key(|group| Reverse(*group.as_bytes()));
		ordered.dedup();

		let mut buffer = GroupBuffer::new(self, operator, &ordered, target, keyspaces);
		buffer.peek();
		let mask = self.occupancy.mask(operator, || self.occupied_keyspaces(operator))?.intersect(keyspaces);
		let mut source = GroupCursorPager::new(operator, &self.persistent, &ordered, mask, buffer.dropped);

		let mut items: Vec<(GroupStateKey, EncodedPodRow)> = Vec::new();
		let mut page: Vec<(EncodedKey, EncodedPodRow)> = Vec::new();
		let mut page_index = 0usize;
		let mut skipped = 0u64;

		while items.len() < target {
			if page_index == page.len() && !source.is_exhausted() {
				record_page_request();
				page = source.next_page(target as u64)?;
				page_index = 0;
				continue;
			}
			let buffered = buffer.peek().cloned();
			let (take_buffer, take_page) = match (&buffered, page.get(page_index)) {
				(None, None) => break,
				(Some(_), None) => (true, false),
				(None, Some(_)) => (false, true),
				(Some((buffer_key, _)), Some((page_key, _))) => {
					match buffer_key.as_encoded().cmp(page_key) {
						Ordering::Less => (true, false),
						Ordering::Greater => (false, true),
						Ordering::Equal => (true, true),
					}
				}
			};
			match buffered {
				Some((key, entry)) if take_buffer => {
					buffer.bump();
					match entry {
						Some(row) => items.push((key, row)),
						None => skipped += 1,
					}
				}
				_ => {
					let (key, row) = &page[page_index];
					items.push((GroupStateKey::bound_unchecked(key.clone()), row.clone()));
				}
			}
			if take_page {
				page_index += 1;
			}
		}

		record_dead_entries(skipped);
		let has_more = items.len() > limit;
		items.truncate(limit);
		Ok(OperatorBatch {
			items,
			has_more,
		})
	}

	#[instrument(name = "store::operator::stored_operators", level = "debug", skip(self))]
	pub fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		let mut operators = self.resident.shared().operators();
		operators.extend(self.resident.operator_queues().operators());
		operators.extend(self.persistent.operators()?);
		operators.sort_unstable();
		operators.dedup();
		Ok(operators)
	}

	pub(crate) fn occupied_keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		self.persistent.keyspaces(operator)
	}

	pub(crate) fn page_source<'a>(
		&'a self,
		operator: OperatorId,
		range: &EncodedKeyRange,
		dropped: bool,
	) -> Result<Box<dyn PageSource + 'a>, StoreOperatorError> {
		if dropped {
			return Ok(Box::new(ExhaustedPager));
		}
		let persistent = &self.persistent;
		let Some(tiers) = self.range.tiers() else {
			return Ok(Box::new(PersistentPager::new(operator, persistent, range)));
		};
		let Some((group, keyspace, start, end)) = keyspace_inner_range_split(range) else {
			let Some(group) = group_inner_range_split(range) else {
				return Ok(Box::new(PersistentPager::new(operator, persistent, range)));
			};
			return Ok(Box::new(GroupKeyspacePager::new(
				tiers,
				operator,
				group,
				persistent,
				keyspaces_of(
					group,
					range,
					self.occupancy.mask(operator, || self.occupied_keyspaces(operator))?,
				),
			)));
		};
		Ok(dispatch(
			keyspace,
			PlanScan {
				tiers,
				operator,
				group,
				persistent,
				start,
				end,
			},
		)
		.flatten()
		.unwrap_or_else(|| Box::new(PersistentPager::new(operator, persistent, range))))
	}

	#[instrument(name = "store::operator::state_range", level = "trace", skip(self), fields(operator = operator.0, limit = limit))]
	pub fn state_range(
		&self,
		operator: OperatorId,
		group: GroupId,
		scan: Scan,
		limit: usize,
	) -> Result<BufferedRange, StoreOperatorError> {
		let range = group_inner_range(group);
		let (start, end) = (range.start.as_ref(), range.end.as_ref());
		Ok(match scan {
			Scan::Forward => self.resident.state_page(operator, start, end, limit),
			Scan::Backward => self.resident.state_last_page(operator, start, end, limit),
		})
	}

	#[instrument(name = "store::operator::state_last_iter", level = "trace", skip(self, range), fields(operator = Empty))]
	pub fn state_last_iter(&self, range: TaggedKeyBoundRange) -> StateLastIter<'_> {
		let (operator, range) =
			inner_range(&range).expect("an operator store range must address operator state");
		Span::current().record("operator", operator.0);
		record_page_request();
		let first = self.resident.state_last_page_shadowed(
			operator,
			range.start.as_ref(),
			range.end.as_ref(),
			STATE_LAST_PAGE,
		);
		let stored_done = first.dropped || self.persistent.is_absent();
		let buffer_done = buffered_rows(&first.items) < STATE_LAST_PAGE;
		let mut buffer_end = range.end.clone();
		if let Some((key, _)) = first.items.last() {
			buffer_end = Bound::Excluded(key.as_encoded().clone());
		}

		StateLastIter {
			store: self,
			operator,
			start: range.start,
			buffer: first.items,
			buffer_index: 0,
			buffer_end,
			buffer_done,
			stored: Vec::new(),
			stored_index: 0,
			stored_end: range.end,
			stored_done,
			failed: false,
		}
	}
}
