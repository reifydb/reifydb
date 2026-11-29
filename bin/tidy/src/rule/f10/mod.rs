// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{FnArg, Signature};

use crate::rule::{Function, position::Line, syntax::Answer};

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	if function.has_fixed_signature() {
		return Vec::new();
	}
	let is_free_question = function.signature.output.is_answer() && function.signature.is_free();
	match is_free_question {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

trait Question {
	fn is_free(&self) -> bool;
}

impl Question for Signature {
	fn is_free(&self) -> bool {
		matches!(self.inputs.first(), Some(FnArg::Typed(_)))
	}
}

#[cfg(test)]
mod tests;
