// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use imbl::{HashMap, OrdMap};
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	key::operator::{
		keyspace::{queue::QueueSpec, timer::TimerWheelKey},
		state::KeyspaceId,
	},
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::value::datetime::DateTime;

pub type Tails = OrdMap<EncodedKey, EncodedPodRow>;

pub type UniqueTimers = HashMap<(TimerKind, [u8; 16]), DateTime>;

#[derive(Clone)]
pub struct Queue {
	lead_len: fn(&[u8]) -> usize,
	leads: OrdMap<EncodedKey, Tails>,
	unique: Option<UniqueTimers>,
	entries: usize,
	bytes: usize,
}

impl Queue {
	pub fn new(spec: &QueueSpec) -> Self {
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
				unique.insert((timer.kind.0, timer.id.0), timer.due.0);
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
		self.entries -= 1;
		self.bytes -= key.len() + row.len();
		if let Some(unique) = self.unique.as_mut() {
			let timer = wheel_key(key);
			let id = (timer.kind.0, timer.id.0);
			if unique.get(&id) == Some(&timer.due.0) {
				unique.remove(&id);
			}
		}
		Some(row)
	}

	pub fn get(&self, key: &[u8]) -> Option<&EncodedPodRow> {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		self.leads.get(lead)?.get(tail)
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

fn is_wheel(spec: &QueueSpec) -> bool {
	spec.id == KeyspaceId::QUEUE_TIMER_WHEEL
}

fn wheel_key(key: &[u8]) -> TimerWheelKey {
	TimerWheelKey::from_suffix_bytes(key)
		.unwrap_or_else(|| panic!("timer wheel key of {} bytes does not decode", key.len()))
}
