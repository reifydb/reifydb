// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{KeyspaceVisitor, dispatch},
			state::{GroupStateKey, OperatorStateKey, group::GroupId},
			traits::Keyspace,
		},
		typed::layout::{KeyLayout, KeyValue},
	},
	state::typed::SuffixBytes,
};
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::{Apply, memory::MemoryPersistent},
	types::{DropMarker, FlushBatch, StagedWrite},
};

impl Apply for MemoryPersistent {
	#[instrument(name = "store::operator::persistent::memory::apply", level = "debug", skip_all)]
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		let mut rows = self.0.rows.lock();
		let mut checkpoints = self.0.checkpoints.lock();
		for drop in &batch.drops {
			let DropMarker::OperatorState(operator) = drop;
			rows.remove(operator);
		}
		for (operator, key, write) in &batch.writes {
			match write {
				StagedWrite::Set(row) => {
					rows.entry(*operator).or_default().insert(key.clone(), row.clone());
				}
				StagedWrite::Remove => {
					if let Some(held) = rows.get_mut(operator) {
						held.remove(key);
						if held.is_empty() {
							rows.remove(operator);
						}
					}
				}
			}
		}
		for (operator, group) in &batch.forgotten {
			if let Some(held) = rows.get_mut(operator) {
				held.retain(|key, _| !forgets(key, *group));
				if held.is_empty() {
					rows.remove(operator);
				}
			}
		}
		for (flow, checkpoint) in &batch.checkpoints {
			match checkpoint {
				Some(checkpoint) => checkpoints.insert(*flow, *checkpoint),
				None => checkpoints.remove(flow),
			};
		}
		Ok(())
	}

	#[instrument(name = "store::operator::persistent::memory::drop_operator", level = "trace", skip_all)]
	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.0.rows.lock().remove(&operator);
		Ok(())
	}
}

fn forgets(key: &GroupStateKey, group: GroupId) -> bool {
	let Some((prefix, keyspace, suffix)) = OperatorStateKey::decode_inner(key.as_encoded().as_slice()) else {
		return false;
	};
	prefix == group
		|| dispatch(
			keyspace,
			LeadingGroup {
				group: prefix,
				suffix,
			},
		)
		.flatten() == Some(group)
}

struct LeadingGroup<'a> {
	group: GroupId,
	suffix: &'a [u8],
}

impl KeyspaceVisitor for LeadingGroup<'_> {
	type Output = Option<GroupId>;

	fn visit<K: Keyspace>(self) -> Self::Output {
		let suffix = <K::Suffix as SuffixBytes>::from_suffix_bytes(self.suffix)?;
		match K::join(self.group, suffix).key_values().first()? {
			KeyValue::Blob24(bytes) => Some(GroupId::from_bytes(*bytes)),
			_ => None,
		}
	}
}
