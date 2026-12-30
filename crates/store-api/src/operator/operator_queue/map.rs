// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Bound};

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
	state::{row_ttl::block::Block, timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::value::{datetime::DateTime, partition::Partition};

use crate::operator::operator_queue::counts::PartitionCounts;

const ROW_HEAP_HEADER: usize = 5 * mem::size_of::<usize>();

const ENTRY_MEMORY: usize = mem::size_of::<(EncodedKey, EncodedPodRow)>() + ROW_HEAP_HEADER;

const LEAD_MEMORY: usize = mem::size_of::<(EncodedKey, Tails)>();

const UNIQUE_MEMORY: usize = 2 * mem::size_of::<((TimerKind, [u8; 16]), DateTime)>();

pub type Tails = OrdMap<EncodedKey, EncodedPodRow>;

pub type UniqueTimers = HashMap<(TimerKind, [u8; 16]), DateTime>;

#[derive(Clone)]
pub struct OperatorQueue {
	lead_len: fn(&[u8]) -> usize,
	leads: OrdMap<EncodedKey, Tails>,
	unique: Option<UniqueTimers>,
	partitions: Option<PartitionCounts>,
	entries: usize,
	rows: usize,
	bytes: usize,
}

impl OperatorQueue {
	pub fn new(spec: &OperatorQueueSpec) -> Self {
		Self {
			lead_len: spec.lead_len,
			leads: OrdMap::new(),
			unique: is_wheel(spec).then(UniqueTimers::new),
			partitions: (spec.id == KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY)
				.then(PartitionCounts::default),
			entries: 0,
			rows: 0,
			bytes: 0,
		}
	}

	pub fn push(&mut self, key: &[u8], row: EncodedPodRow) {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		let added = row.len();
		let counted = self.partitions.is_some().then(|| row.clone());
		let tails = self.leads.entry(EncodedKey::new(lead)).or_default();
		let old = tails.insert(EncodedKey::new(tail), row);
		match &old {
			Some(old) => self.bytes = self.bytes - old.len() + added,
			None => {
				self.entries += 1;
				self.bytes += key.len() + added;
			}
		}
		self.count_rows(old.as_ref(), counted.as_ref());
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
		self.count_rows(Some(row), None);
		if let Some(unique) = self.unique.as_mut() {
			let timer = wheel_key(key);
			let id = (timer.kind.0, timer_id(timer.key.0.as_bytes()));
			if unique.get(&id) == Some(&timer.due.0) {
				unique.remove(&id);
			}
		}
	}

	fn count_rows(&mut self, old: Option<&EncodedPodRow>, new: Option<&EncodedPodRow>) {
		if let Some(partitions) = self.partitions.as_mut() {
			self.rows = self.rows + new.map_or(0, Block::rows_in) - old.map_or(0, Block::rows_in);
			partitions.replace(old, new);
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

	pub fn leads(&self) -> &OrdMap<EncodedKey, Tails> {
		&self.leads
	}

	pub fn unique_due(&self, kind: TimerKind, id: &[u8; 16]) -> Option<DateTime> {
		self.unique.as_ref()?.get(&(kind, *id)).copied()
	}

	pub fn last_in_lead(&self, key: &[u8]) -> Option<(EncodedKey, &EncodedPodRow)> {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		let (lead, tails) = self.leads.get_key_value(lead)?;
		tails.get_prev(tail).map(|(tail, row)| (joined(lead, tail), row))
	}

	pub fn first_after(&self, key: &[u8]) -> Option<(EncodedKey, &EncodedPodRow)> {
		let (lead, tail) = key.split_at((self.lead_len)(key));
		let (lead, tails) = self.leads.get_key_value(lead)?;
		tails.range::<_, [u8]>((Bound::Excluded(tail), Bound::Unbounded))
			.next()
			.map(|(tail, row)| (joined(lead, tail), row))
	}

	pub fn holds(&self, partition: &Partition) -> bool {
		self.partitions.as_ref().is_some_and(|partitions| partitions.rows(partition) > 0)
	}

	pub fn rows(&self) -> usize {
		match self.partitions {
			Some(_) => self.rows,
			None => self.entries,
		}
	}

	pub fn memory(&self) -> usize {
		self.bytes
			+ self.entries * ENTRY_MEMORY
			+ self.leads.len() * LEAD_MEMORY
			+ self.unique.as_ref().map_or(0, |unique| unique.len() * UNIQUE_MEMORY)
			+ self.partitions.as_ref().map_or(0, PartitionCounts::memory)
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
