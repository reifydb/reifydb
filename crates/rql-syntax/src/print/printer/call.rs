// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Printer;
use crate::{
	ast::ast::Ast,
	print::{Side, error::PrintError, precedence::Precedence},
	token::keyword::is_keyword,
};

impl Printer<'_> {
	pub(crate) fn call_arguments(&mut self, open: &str, nodes: &[Ast], close: &str) -> Result<(), PrintError> {
		self.out.push_str(open);
		for (i, node) in nodes.iter().enumerate() {
			if i > 0 {
				self.out.push_str(", ");
			}
			self.call_argument = Some(self.out.len());
			self.node(node, Precedence::None, Side::Left)?;
		}
		self.out.push_str(close);
		Ok(())
	}

	pub(crate) fn starts_call_argument(&self, node: &Ast) -> bool {
		self.call_argument == Some(self.out.len())
			&& matches!(node, Ast::Identifier(identifier) if is_keyword(identifier.token.text()))
	}
}
