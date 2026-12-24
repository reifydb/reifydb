// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use imbl::{HashMap, OrdMap};
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	key::operator::{
		keyspace::{
			operator_queue::OperatorQueueSpec,
			timer::{TimerWheelKey, timer_id},
		},
		state::KeyspaceId,
	},
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::value::datetime::DateTime;

pub type Tails = OrdMap<EncodedKey, EncodedPodRow>;

pub type UniqueTimers = HashMap<(TimerKind, [u8; 16]), DateTime>;

#[derive(Clone)]
pub struct OperatorQueue {
	lead_len: fn(&[u8]) -> usize,
	leads: OrdMap<EncodedKey, Tails>,
	unique: Option<UniqueTimers>,
	entries: usize,
	bytes: usize,
}

impl OperatorQueue {
	pub fn new(spec: &OperatorQueueSpec) -> Self {
		Self {
			lead_len: spec.lead_len,
			leads: OrdMap::new(),
			unique: is_wheel(spec).then(UniqueTimers::new),
			entries: 0,
			bytes: 0,
		}
	}

	pub fn push(&mut self, key: &[u8], row: EncodedPodRow) {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		let added = row.len();
		let tails = self.leads.entry(EncodedKey::new(lead)).or_default();
		match tails.insert(EncodedKey::new(tail), row) {
			Some(old) => self.bytes = self.bytes - old.len() + added,
			None => {
				self.entries += 1;
				self.bytes += key.len() + added;
			}
		}
		if let Some(unique) = self.unique.as_mut() {
			let timer = wheel_key(key);
			if timer.kind.0.is_unique() {
				unique.insert((timer.kind.0, timer_id(timer.key.0.as_bytes())), timer.due.0);
			}
		}
	}

	pub fn remove(&mut self, key: &[u8]) -> Option<EncodedPodRow> {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		let tails = self.leads.get_mut(lead)?;
		let row = tails.remove(tail)?;
		if tails.is_empty() {
			self.leads.remove(lead);
		}
		self.forget(key, &row);
		Some(row)
	}

	fn forget(&mut self, key: &[u8], row: &EncodedPodRow) {
		self.entries -= 1;
		self.bytes -= key.len() + row.len();
		if let Some(unique) = self.unique.as_mut() {
			let timer = wheel_key(key);
			let id = (timer.kind.0, timer_id(timer.key.0.as_bytes()));
			if unique.get(&id) == Some(&timer.due.0) {
				unique.remove(&id);
			}
		}
	}

	pub fn get(&self, key: &[u8]) -> Option<&EncodedPodRow> {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		self.leads.get(lead)?.get(tail)
	}

	pub fn pop_through(
		&mut self,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Vec<(EncodedKey, EncodedPodRow)> {
		let mut popped = Vec::new();
		if past(from, through) {
			return popped;
		}
		while popped.len() < limit {
			let Some((lead, tails)) = self
				.leads
				.range::<_, [u8]>((from, Bound::Included(through)))
				.next()
				.map(|(lead, tails)| (lead.clone(), tails.clone()))
			else {
				break;
			};
			let room = limit - popped.len();
			let taken: Vec<(EncodedKey, EncodedPodRow)> = if tails.len() <= room {
				self.leads.remove(lead.as_slice());
				tails.into_iter().collect()
			} else {
				let taken: Vec<(EncodedKey, EncodedPodRow)> = tails
					.iter()
					.take(room)
					.map(|(tail, row)| (tail.clone(), row.clone()))
					.collect();
				let rest = self.leads.get_mut(lead.as_slice()).expect("the lead was just read");
				for (tail, _) in &taken {
					rest.remove(tail.as_slice());
				}
				taken
			};
			for (tail, row) in taken {
				let key = joined(&lead, &tail);
				self.forget(key.as_slice(), &row);
				popped.push((key, row));
			}
		}
		popped
	}

	pub fn peek(&self, from: Bound<&[u8]>, limit: usize) -> Vec<(EncodedKey, EncodedPodRow)> {
		self.leads
			.range::<_, [u8]>((from, Bound::Unbounded))
			.flat_map(|(lead, tails)| {
				tails.iter().map(move |(tail, row)| (joined(lead, tail), row.clone()))
			})
			.take(limit)
			.collect()
	}

	pub fn walk(&self, visit: &mut dyn FnMut(EncodedKey, &EncodedPodRow) -> bool) {
		for (lead, tails) in self.leads.iter() {
			for (tail, row) in tails.iter() {
				if !visit(joined(lead, tail), row) {
					return;
				}
			}
		}
	}

	pub fn first(&self) -> Option<(&EncodedKey, &Tails)> {
		self.leads.get_min().map(|(lead, tails)| (lead, tails))
	}

	pub(crate) fn leads(&self) -> &OrdMap<EncodedKey, Tails> {
		&self.leads
	}

	pub fn unique_due(&self, kind: TimerKind, id: &[u8; 16]) -> Option<DateTime> {
		self.unique.as_ref()?.get(&(kind, *id)).copied()
	}

	pub fn entries(&self) -> usize {
		self.entries
	}

	pub fn bytes(&self) -> usize {
		self.bytes
	}

	pub fn is_empty(&self) -> bool {
		self.entries == 0
	}
}

fn past(from: Bound<&[u8]>, through: &[u8]) -> bool {
	match from {
		Bound::Included(start) => start > through,
		Bound::Excluded(start) => start >= through,
		Bound::Unbounded => false,
	}
}

fn joined(lead: &EncodedKey, tail: &EncodedKey) -> EncodedKey {
	let mut key = Vec::with_capacity(lead.len() + tail.len());
	key.extend_from_slice(lead.as_slice());
	key.extend_from_slice(tail.as_slice());
	EncodedKey::new(key)
}

fn is_wheel(spec: &OperatorQueueSpec) -> bool {
	spec.id == KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL
}

fn wheel_key(key: &[u8]) -> TimerWheelKey {
	TimerWheelKey::from_suffix_bytes(key)
		.unwrap_or_else(|| panic!("timer wheel key of {} bytes does not decode", key.len()))
}
