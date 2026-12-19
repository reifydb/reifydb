// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{instruction::Instruction, nodes};
use reifydb_value::error::ValueError;

use crate::{compiler::InstructionCompiler, plan::physical};

impl InstructionCompiler {
	pub(crate) fn compile_assert_block(&mut self, node: physical::AssertBlockNode) -> Result<(), ValueError> {
		let expect_error = node.expect_error;
		self.emit(Instruction::AssertBlock(nodes::AssertBlockNode {
			rql: node.rql,
			expect_error: node.expect_error,
			message: node.message,
		}));
		if expect_error {
			self.emit(Instruction::Pop);
		}
		Ok(())
	}
}
