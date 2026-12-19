// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{instruction::Instruction, nodes, query::QueryPlan};
use reifydb_rql_syntax::bump::BumpBox;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{
		InstructionCompiler,
		instruction::hidden_queue_column,
		materialize::{materialize_query_plan, materialize_returning},
	},
	plan::physical,
};

impl InstructionCompiler {
	pub(crate) fn compile_delete(
		&mut self,
		node: physical::mutate::node::DeleteTableNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::Delete(nodes::mutate::DeleteTableNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_delete_ring_buffer(
		&mut self,
		node: physical::mutate::node::DeleteRingBufferNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::DeleteRingBuffer(nodes::mutate::DeleteRingBufferNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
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
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_delete_series(
		&mut self,
		node: physical::mutate::node::DeleteSeriesNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::DeleteSeries(nodes::mutate::DeleteSeriesNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_insert_table(
		&mut self,
		node: physical::mutate::node::InsertTableNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::InsertTable(nodes::mutate::InsertTableNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_insert_ring_buffer(
		&mut self,
		node: physical::mutate::node::InsertRingBufferNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::InsertRingBuffer(nodes::mutate::InsertRingBufferNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_insert_dictionary(
		&mut self,
		node: physical::mutate::node::InsertDictionaryNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::InsertDictionary(nodes::mutate::InsertDictionaryNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_insert_series(
		&mut self,
		node: physical::mutate::node::InsertSeriesNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::InsertSeries(nodes::mutate::InsertSeriesNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_update_table(
		&mut self,
		node: physical::mutate::node::UpdateTableNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::Update(nodes::mutate::UpdateTableNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_update_ring_buffer(
		&mut self,
		node: physical::mutate::node::UpdateRingBufferNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::UpdateRingBuffer(nodes::mutate::UpdateRingBufferNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_update_series(
		&mut self,
		node: physical::mutate::node::UpdateSeriesNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::UpdateSeries(nodes::mutate::UpdateSeriesNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			target: node.target,
			returning: materialize_returning(node.returning)?,
		}));
		self.emit_output();
		Ok(())
	}
}
