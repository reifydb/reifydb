// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::bump::BumpBox;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{InstructionCompiler, instruction::hidden_queue_column, materialize::materialize_query_plan},
	instruction::Instruction,
	nodes,
	plan::physical,
	query::QueryPlan,
};

impl InstructionCompiler {
	pub(crate) fn compile_delete(
		&mut self,
		node: physical::mutate::node::DeleteTableNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::Delete(nodes::mutate::DeleteTableNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			target: node.target,
			returning: node.returning,
		}));
		self.emit(Instruction::Emit);
		Ok(())
	}

	pub(crate) fn compile_delete_ring_buffer(
		&mut self,
		node: physical::mutate::node::DeleteRingBufferNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::DeleteRingBuffer(nodes::mutate::DeleteRingBufferNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			target: node.target,
			returning: node.returning,
		}));
		self.emit(Instruction::Emit);
		Ok(())
	}

	pub(crate) fn compile_insert_queue(
		&mut self,
		node: physical::mutate::node::InsertQueueNode<'_>,
	) -> Result<(), ValueError> {
		let has_deduplication = node.deduplication_key.is_some();
		let has_not_before = node.not_before.is_some();
		let input = materialize_query_plan(BumpBox::into_inner(node.input))?;
		let input = if has_deduplication || has_not_before {
			let mut extend = Vec::with_capacity(2);
			if let Some(expression) = node.deduplication_key {
				extend.push(hidden_queue_column(nodes::QUEUE_DEDUPLICATION_KEY_FIELD, expression));
			}
			if let Some(expression) = node.not_before {
				extend.push(hidden_queue_column(nodes::QUEUE_NOT_BEFORE_FIELD, expression));
			}
			QueryPlan::Extend(nodes::ExtendNode {
				input: Some(Box::new(input)),
				extend,
			})
		} else {
			input
		};
		self.emit(Instruction::InsertQueue(nodes::mutate::InsertQueueNode {
			input: Box::new(input),
			target: node.target,
			has_deduplication,
			has_not_before,
			returning: node.returning,
		}));
		self.emit(Instruction::Emit);
		Ok(())
	}

	pub(crate) fn compile_delete_series(
		&mut self,
		node: physical::mutate::node::DeleteSeriesNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::DeleteSeries(nodes::mutate::DeleteSeriesNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			target: node.target,
			returning: node.returning,
		}));
		self.emit(Instruction::Emit);
		Ok(())
	}
}
