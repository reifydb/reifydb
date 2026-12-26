// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{buffer::Frozen, operator_queue::FrozenOperatorQueues, types::FlushBatch};

pub(crate) struct Taken {
	pub(crate) batch: FlushBatch,
	pub(crate) frozen: Frozen,
	pub(crate) queues: Vec<FrozenOperatorQueues>,
}

impl Taken {
	pub(crate) fn collect(&mut self) {
		let forgotten = self.batch.forgotten.iter().copied().collect();
		self.batch.writes = self.frozen.writes(&forgotten);
		self.batch.operator_queues = self.queues.iter().flat_map(FrozenOperatorQueues::changes).collect();
	}
}
