// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::OperatorId;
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
