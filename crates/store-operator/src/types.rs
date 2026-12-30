// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::{interface::operator::FlowCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::state::{GroupStateKey, group::GroupId},
};
use reifydb_store_api::operator::types::{DropMarker, StagedWrite};
use reifydb_value::byte_size::ByteSize;

use crate::operator_queue::OperatorQueueFlush;

#[derive(Default)]
pub struct FlushBatch {
	pub writes: Vec<(OperatorId, GroupStateKey, StagedWrite)>,
	pub checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	pub drops: Vec<DropMarker>,
	pub forgotten: Vec<(OperatorId, GroupId)>,
	pub operator_queues: Vec<OperatorQueueFlush>,
	pub bytes: ByteSize,
	pub through: Option<Lsn>,
}

impl FlushBatch {
	pub fn is_empty(&self) -> bool {
		self.writes.is_empty()
			&& self.checkpoints.is_empty()
			&& self.drops.is_empty()
			&& self.forgotten.is_empty()
			&& self.operator_queues.is_empty()
	}
}
