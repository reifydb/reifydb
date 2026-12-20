// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, ops::Bound, slice};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, group::GroupId, mask::KeyspaceMask, range::group_inner_range},
	metrics::scan::{record_memory_rows_read, record_page_request},
};

use crate::{
	error::StoreOperatorError,
	persistent::Page as PersistentPage,
	store::{
		layers::StateLayers,
		state::{STATE_LAST_PAGE, StateLastIter, buffered_rows},
	},
	types::Scan,
};

pub(crate) struct GroupBuffer<'a> {
	layers: &'a StateLayers<'a>,
	operator: OperatorId,
	groups: &'a [GroupId],
	next: usize,
	lower: Bound<EncodedKey>,
	end: Bound<EncodedKey>,
	items: Vec<(GroupStateKey, Option<EncodedPodRow>)>,
	at: usize,
	drained: bool,
	pub(crate) dropped: bool,
	target: usize,
	keyspaces: KeyspaceMask,
}

impl<'a> GroupBuffer<'a> {
	pub(crate) fn new(
		layers: &'a StateLayers<'a>,
		operator: OperatorId,
		groups: &'a [GroupId],
		target: usize,
		keyspaces: KeyspaceMask,
	) -> Self {
		Self {
			layers,
			operator,
			groups,
			next: 0,
			lower: Bound::Unbounded,
			end: Bound::Unbounded,
			items: Vec::new(),
			at: 0,
			drained: true,
			dropped: false,
			target,
			keyspaces,
		}
	}

	fn open(&mut self) -> bool {
		let Some(group) = self.groups.get(self.next) else {
			return false;
		};
		self.next += 1;
		let range = group_inner_range(*group);
		self.lower = range.start;
		self.end = range.end;
		self.items = Vec::new();
		self.at = 0;
		self.drained = false;
		true
	}

	fn fill(&mut self) {
		record_page_request();
		let page = self.layers.page(
			self.operator,
			self.lower.as_ref(),
			self.end.as_ref(),
			self.target,
			Scan::Forward,
		);
		self.dropped |= page.dropped;
		record_memory_rows_read(buffered_rows(&page.items) as u64);
		self.drained = buffered_rows(&page.items) < self.target;
		if let Some((key, _)) = page.items.last() {
			self.lower = Bound::Excluded(key.as_encoded().clone());
		}
		let keyspaces = self.keyspaces;
		self.items = page
			.items
			.into_iter()
			.filter(|(key, _)| key.keyspace().is_some_and(|keyspace| keyspaces.holds(keyspace)))
			.collect();
		self.at = 0;
	}

	pub(crate) fn peek(&mut self) -> Option<&(GroupStateKey, Option<EncodedPodRow>)> {
		loop {
			if self.at < self.items.len() {
				return self.items.get(self.at);
			}
			if !self.drained {
				self.fill();
				continue;
			}
			if !self.open() {
				return None;
			}
		}
	}

	pub(crate) fn bump(&mut self) {
		self.at += 1;
	}
}
impl Iterator for StateLastIter<'_> {
	type Item = Result<(EncodedKey, EncodedPodRow), StoreOperatorError>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.failed {
			return None;
		}
		loop {
			if self.buffer_index == self.buffer.len() && !self.buffer_done {
				record_page_request();
				let page = self.layers.page(
					self.operator,
					self.start.as_ref(),
					self.buffer_end.as_ref(),
					STATE_LAST_PAGE,
					Scan::Backward,
				);
				if self.stored_epoch.is_some_and(|epoch| epoch != self.layers.settle_epoch()) {
					self.stored.clear();
					self.stored_index = 0;
					self.stored_end = match &self.last {
						Some(key) => Bound::Excluded(key.clone()),
						None => self.end.clone(),
					};
					self.stored_done = page.dropped;
				}
				self.buffer = page.items;
				self.buffer_index = 0;
				self.buffer_done = buffered_rows(&self.buffer) < STATE_LAST_PAGE;
				if let Some((key, _)) = self.buffer.last() {
					self.buffer_end = Bound::Excluded(key.as_encoded().clone());
				}
			}
			if self.stored_index == self.stored.len() && !self.stored_done {
				record_page_request();
				let Some(disk) = self.layers.disk else {
					self.stored_done = true;
					continue;
				};
				self.stored_epoch = Some(self.layers.settle_epoch());
				let batch = match disk.persistent.ranges_batch(
					self.operator,
					slice::from_ref(&EncodedKeyRange::new(
						self.start.clone(),
						self.stored_end.clone(),
					)),
					None,
					STATE_LAST_PAGE as u64,
					Scan::Backward,
				) {
					Ok(batch) => batch,
					Err(error) => {
						self.failed = true;
						return Some(Err(error));
					}
				};
				self.stored_done = !batch.has_more;
				self.stored =
					batch.items.into_iter().map(|(key, row)| (key.into_encoded(), row)).collect();
				self.stored_index = 0;
				if let Some((key, _)) = self.stored.last() {
					self.stored_end = Bound::Excluded(key.clone());
				}
			}

			let buffered = self.buffer.get(self.buffer_index).cloned();
			let stored = self.stored.get(self.stored_index).cloned();
			let consumed = match (buffered, stored) {
				(None, None) => return None,
				(Some((key, entry)), None) => {
					self.buffer_index += 1;
					(key.into_encoded(), entry)
				}
				(None, Some((key, row))) => {
					self.stored_index += 1;
					(key, Some(row))
				}
				(Some((buffer_key, entry)), Some((stored_key, stored_row))) => {
					match buffer_key.as_encoded().cmp(&stored_key) {
						Ordering::Greater => {
							self.buffer_index += 1;
							(buffer_key.into_encoded(), entry)
						}
						Ordering::Less => {
							self.stored_index += 1;
							(stored_key, Some(stored_row))
						}
						Ordering::Equal => {
							self.buffer_index += 1;
							self.stored_index += 1;
							(buffer_key.into_encoded(), entry)
						}
					}
				}
			};
			self.last = Some(consumed.0.clone());
			if let (key, Some(row)) = consumed {
				return Some(Ok((key, row)));
			}
		}
	}
}
