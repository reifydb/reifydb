// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId};
use reifydb_rql_plan::nodes::RingBufferScanNode;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::compiler::{CompileOperator, FlowCompiler};

pub(crate) struct RingBufferScanCompiler {
	pub ringbuffer_scan: RingBufferScanNode,
}

impl From<RingBufferScanNode> for RingBufferScanCompiler {
	fn from(ringbuffer_scan: RingBufferScanNode) -> Self {
		Self {
			ringbuffer_scan,
		}
	}
}

impl CompileOperator for RingBufferScanCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let ringbuffer = self.ringbuffer_scan.source.def();
		let time_domain = ringbuffer.time.domain();
		let ringbuffer_id = ringbuffer.id;
		compiler.add_node(
			txn,
			OperatorDef::SourceRingBuffer {
				ringbuffer: ringbuffer_id,
				time_domain,
			},
		)
	}
}
