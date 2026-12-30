// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{interface::catalog::flow::OperatorId, key::operator::state::GroupStateKey};
use reifydb_store_api::operator::{error::StoreOperatorError, types::BufferedState};
use tracing::instrument;

use crate::{
	filter::Screen,
	persistent::{Enumerate, Fetch, Measure},
	store::{
		layers::{Disk, StateLayers},
		state::{PresenceProbe, operator_queue_target},
	},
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
				PresenceProbe::Persistent
					if self.disk.is_some_and(|disk| {
						disk.flush.point_cache().get(*operator, key).is_some()
					}) =>
				{
					existed.push(true)
				}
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
			for (index, exists) in indexes.into_iter().zip(disk.screened_exists(operator, &keys)?) {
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

		let cache = self.disk.map(|disk| disk.flush.point_cache());
		let seen = cache.map(|cache| cache.epoch());
		let mut found: Vec<Option<EncodedPodRow>> = Vec::with_capacity(unique.len());
		let mut misses: Vec<usize> = Vec::new();
		for (index, state) in self.lookup(operator, &encoded).into_iter().enumerate() {
			match state {
				BufferedState::Row(row) => found.push(Some(row)),
				BufferedState::Tombstone | BufferedState::Dropped => found.push(None),
				BufferedState::Absent => {
					match cache.and_then(|cache| cache.get(operator, unique[index])) {
						Some(row) => found.push(Some(row)),
						None => {
							found.push(None);
							misses.push(index);
						}
					}
				}
			}
		}

		if let Some(disk) = self.disk.as_ref().filter(|_| !misses.is_empty()) {
			let fetch: Vec<&GroupStateKey> = misses.iter().map(|index| unique[*index]).collect();
			for (index, row) in misses.into_iter().zip(disk.screened_get(operator, &fetch)?) {
				if let (Some(cache), Some(seen), Some(row)) = (cache, seen, row.as_ref()) {
					cache.admit_read(operator, unique[index], row, seen);
				}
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
}

impl Disk<'_> {
	fn screened_get(
		&self,
		operator: OperatorId,
		keys: &[&GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		let (screen, ask) = self.screen(operator, keys);
		let fetched = match ask.is_empty() {
			true => Vec::new(),
			false => self.persistent.get(operator, &ask)?,
		};
		self.flush.filters().fetched(&screen, ask.len(), fetched.iter().filter(|row| row.is_some()).count());
		Ok(spread(&screen, keys.len(), fetched, None))
	}

	fn screened_exists(
		&self,
		operator: OperatorId,
		keys: &[&GroupStateKey],
	) -> Result<Vec<bool>, StoreOperatorError> {
		let (screen, ask) = self.screen(operator, keys);
		let fetched = match ask.is_empty() {
			true => Vec::new(),
			false => self.persistent.state_exists(operator, &ask)?,
		};
		self.flush.filters().fetched(&screen, ask.len(), fetched.iter().filter(|exists| **exists).count());
		Ok(spread(&screen, keys.len(), fetched, false))
	}

	fn screen<'k>(&self, operator: OperatorId, keys: &[&'k GroupStateKey]) -> (Screen, Vec<&'k GroupStateKey>) {
		let encoded: Vec<&EncodedKey> = keys.iter().map(|key| key.as_encoded()).collect();
		let screen = self.flush.filters().screen(operator, &encoded);
		let ask = match &screen {
			Screen::NotReady => keys.to_vec(),
			Screen::Ready(maybe) => {
				keys.iter().zip(maybe).filter(|(_, maybe)| **maybe).map(|(key, _)| *key).collect()
			}
		};
		(screen, ask)
	}
}

fn spread<T: Clone>(screen: &Screen, len: usize, fetched: Vec<T>, absent: T) -> Vec<T> {
	match screen {
		Screen::NotReady => fetched,
		Screen::Ready(maybe) => {
			let mut fetched = fetched.into_iter();
			let answers: Vec<T> = maybe
				.iter()
				.map(|maybe| match maybe {
					true => {
						fetched.next().expect("sqlite answers every key the filter let through")
					}
					false => absent.clone(),
				})
				.collect();
			debug_assert_eq!(answers.len(), len);
			answers
		}
	}
}
