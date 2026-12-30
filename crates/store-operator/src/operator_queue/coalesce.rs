// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use imbl::ordmap::DiffItem;
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_store_api::operator::operator_queue::map::{OperatorQueue, Tails};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperatorQueueDelete {
	Lead(EncodedKey),
	Range {
		first: EncodedKey,
		last: EncodedKey,
	},
	Key(EncodedKey),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OperatorQueueChanges {
	pub deletes: Vec<OperatorQueueDelete>,
	pub upserts: Vec<(EncodedKey, EncodedPodRow)>,
}

impl OperatorQueueChanges {
	pub fn is_empty(&self) -> bool {
		self.deletes.is_empty() && self.upserts.is_empty()
	}
}

pub fn coalesce(flushed: &OperatorQueue, current: &OperatorQueue) -> OperatorQueueChanges {
	let mut changes = OperatorQueueChanges::default();
	for item in flushed.leads().diff(current.leads()) {
		match item {
			DiffItem::Add(lead, tails) => {
				for (tail, row) in tails.iter() {
					changes.upserts.push((join(lead, tail), row.clone()));
				}
			}
			DiffItem::Remove(lead, _) => changes.deletes.push(OperatorQueueDelete::Lead(lead.clone())),
			DiffItem::Update {
				old: (lead, old),
				new: (_, new),
			} => coalesce_tails(lead, old, new, &mut changes),
		}
	}
	changes
}

fn coalesce_tails(lead: &EncodedKey, old: &Tails, new: &Tails, changes: &mut OperatorQueueChanges) {
	let mut run: Option<(&EncodedKey, &EncodedKey)> = None;
	for item in old.diff(new) {
		match item {
			DiffItem::Remove(tail, _) => {
				run = match run {
					Some((first, last))
						if new.range::<_, EncodedKey>(last..=tail).next().is_none() =>
					{
						Some((first, tail))
					}
					Some(done) => {
						changes.deletes.push(delete_of(lead, done));
						Some((tail, tail))
					}
					None => Some((tail, tail)),
				};
			}
			DiffItem::Add(tail, row)
			| DiffItem::Update {
				new: (tail, row),
				..
			} => changes.upserts.push((join(lead, tail), row.clone())),
		}
	}
	if let Some(done) = run {
		changes.deletes.push(delete_of(lead, done));
	}
}

fn delete_of(lead: &EncodedKey, (first, last): (&EncodedKey, &EncodedKey)) -> OperatorQueueDelete {
	match first == last {
		true => OperatorQueueDelete::Key(join(lead, first)),
		false => OperatorQueueDelete::Range {
			first: join(lead, first),
			last: join(lead, last),
		},
	}
}

fn join(lead: &EncodedKey, tail: &EncodedKey) -> EncodedKey {
	let mut key = Vec::with_capacity(lead.as_slice().len() + tail.as_slice().len());
	key.extend_from_slice(lead.as_slice());
	key.extend_from_slice(tail.as_slice());
	EncodedKey::new(key)
}
