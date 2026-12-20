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
		operator::state::{GroupStateKey, group::GroupId, mask::KeyspaceMask, range::inner_range},
	},
	metrics::scan::{record_dead_entries, record_page_request},
};
use tracing::{Span, field::Empty, instrument, warn};

use crate::{
	error::StoreOperatorError,
	persistent::{Enumerate, Fetch, Measure},
	store::{
		layers::StateLayers,
		pager::{ExhaustedPager, PageSource, group_cursor::GroupCursorPager, persistent::PersistentPager},
		state::{
			PresenceProbe, STATE_LAST_PAGE, StateLastIter, buffered_rows, last::GroupBuffer,
			operator_queue_target,
		},
	},
	types::{BufferedState, OperatorBatch, Scan},
};

impl StateLayers<'_> {
	#[instrument(name = "store::operator::state_exists", level = "trace", skip(self, probes), fields(probe_count = probes.len()))]
	pub(crate) fn state_exists(
		&self,
		probes: &[(OperatorId, GroupStateKey)],
	) -> Result<Vec<bool>, StoreOperatorError> {
		let mut existed: Vec<bool> = Vec::with_capacity(probes.len());
		let mut residual: HashMap<OperatorId, (Vec<usize>, Vec<&GroupStateKey>)> = HashMap::new();
		for (index, (operator, key)) in probes.iter().enumerate() {
			if let Some((queue, suffix)) = operator_queue_target(key) {
				existed.push(self.queues.contains(*operator, queue, suffix));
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
		let Some(disk) = &self.disk else {
			return Ok(existed);
		};
		for (operator, (indexes, keys)) in residual {
			for (index, exists) in indexes.into_iter().zip(disk.persistent.state_exists(operator, &keys)?) {
				existed[index] = exists;
			}
		}
		Ok(existed)
	}

	fn resolve_presence(&self, operator: OperatorId, key: &EncodedKey) -> PresenceProbe {
		match self.lookup(operator, &[key]).pop() {
			Some(BufferedState::Row(_)) => return PresenceProbe::Known(true),
			Some(BufferedState::Tombstone | BufferedState::Dropped) => return PresenceProbe::Known(false),
			Some(BufferedState::Absent) | None => {}
		}
		match self.disk {
			Some(_) => PresenceProbe::Persistent,
			None => PresenceProbe::Known(false),
		}
	}

	#[instrument(name = "store::operator::state_get", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub(crate) fn state_get(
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
		for (index, state) in self.lookup(operator, &encoded).into_iter().enumerate() {
			match state {
				BufferedState::Row(row) => found.push(Some(row)),
				BufferedState::Tombstone | BufferedState::Dropped => found.push(None),
				BufferedState::Absent => {
					found.push(None);
					misses.push(index);
				}
			}
		}

		if let Some(disk) = self.disk.as_ref().filter(|_| !misses.is_empty()) {
			let fetch: Vec<&GroupStateKey> = misses.iter().map(|index| unique[*index]).collect();
			for (index, row) in misses.into_iter().zip(disk.persistent.get(operator, &fetch)?) {
				found[index] = row;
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
		let Some(disk) = &self.disk else {
			return Ok(None);
		};
		Ok(disk.persistent.get(operator, &[GroupStateKey::bound_unchecked(key.clone())])?.pop().flatten())
	}

	#[instrument(name = "store::operator::group_pages", level = "trace", skip(self, groups), fields(operator = operator.0, group_count = groups.len(), rows = rows.rows()))]
	pub(crate) fn group_pages(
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

		let _settle = self.read_guard();
		let mut buffer = GroupBuffer::new(self, operator, &ordered, target, keyspaces);
		buffer.peek();
		let persistent = self.disk.as_ref().map(|disk| disk.persistent);
		let mut source = GroupCursorPager::new(operator, persistent, &ordered, keyspaces, buffer.dropped);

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
	pub(crate) fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		let mut operators = self.buffer.operators();
		operators.extend(self.queues.operators());
		if let Some(disk) = &self.disk {
			operators.extend(disk.persistent.operators()?);
		}
		operators.sort_unstable();
		operators.dedup();
		Ok(operators)
	}

	pub(crate) fn page_source(
		&self,
		operator: OperatorId,
		range: &EncodedKeyRange,
		dropped: bool,
	) -> Box<dyn PageSource + '_> {
		match (&self.disk, dropped) {
			(Some(disk), false) => Box::new(PersistentPager::new(operator, disk.persistent, range)),
			_ => Box::new(ExhaustedPager),
		}
	}
}

impl<'a> StateLayers<'a> {
	#[instrument(name = "store::operator::state_last_iter", level = "trace", skip(self, range), fields(operator = Empty))]
	pub(crate) fn state_last_iter(&self, range: TaggedKeyBoundRange) -> StateLastIter<'a> {
		let (operator, range) =
			inner_range(&range).expect("an operator store range must address operator state");
		Span::current().record("operator", operator.0);
		record_page_request();
		let first =
			self.page(operator, range.start.as_ref(), range.end.as_ref(), STATE_LAST_PAGE, Scan::Backward);
		let stored_done = first.dropped || self.disk.is_none();
		let buffer_done = buffered_rows(&first.items) < STATE_LAST_PAGE;
		let mut buffer_end = range.end.clone();
		if let Some((key, _)) = first.items.last() {
			buffer_end = Bound::Excluded(key.as_encoded().clone());
		}

		StateLastIter {
			layers: *self,
			operator,
			start: range.start,
			end: range.end.clone(),
			last: None,
			stored_epoch: None,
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
