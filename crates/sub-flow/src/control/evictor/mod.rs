// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::commit::queue::CommitQueuePosition;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::actor::{
	context::Context,
	system::{ActorConfig, ActorHandle},
	traits::{Actor, Directive},
};
use reifydb_store_operator::{api::Checkpoints, store::OperatorStore};

pub type FlowQueueEvictorHandle = ActorHandle<EvictorMessage>;

pub enum EvictorMessage {
	Evict {
		scan_cursor: CommitVersion,
	},
}

pub struct FlowQueueEvictor {
	operators: OperatorStore,
	queue_position: CommitQueuePosition,
}

impl FlowQueueEvictor {
	pub fn new(operators: OperatorStore, queue_position: CommitQueuePosition) -> Self {
		Self {
			operators,
			queue_position,
		}
	}
}

pub(crate) fn evict_position(operators: &OperatorStore, scan_cursor: CommitVersion) -> CommitVersion {
	match operators.lowest_checkpoint() {
		Ok(Some(checkpoint)) => checkpoint.min(scan_cursor),
		Ok(None) => scan_cursor,
		Err(e) => panic!("flow queue evictor cannot read the lowest flow checkpoint: {e}"),
	}
}

impl Actor for FlowQueueEvictor {
	type State = ();
	type Message = EvictorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			EvictorMessage::Evict {
				scan_cursor,
			} => self.queue_position.advance(evict_position(&self.operators, scan_cursor)),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

#[cfg(test)]
mod tests;
