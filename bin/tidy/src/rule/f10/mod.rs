// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{FnArg, GenericArgument, PathArguments, ReturnType, Signature, Type, TypePath};

use crate::rule::{Function, position::Line};

const ANSWER: &str = "bool";
const FALLIBLE: &str = "Result";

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

trait Answer {
	fn is_answer(&self) -> bool;
}

impl Answer for ReturnType {
	fn is_answer(&self) -> bool {
		let ReturnType::Type(_, returned) = self else {
			return false;
		};
		returned.is_answer()
	}
}

impl Answer for Type {
	fn is_answer(&self) -> bool {
		let Type::Path(path) = self else {
			return false;
		};
		if path.is_bool() {
			return true;
		}
		let Some(segment) = path.path.segments.last() else {
			return false;
		};
		let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
			return false;
		};
		let Some(GenericArgument::Type(Type::Path(first))) = arguments.args.first() else {
			return false;
		};
		segment.ident == FALLIBLE && first.is_bool()
	}
}

trait BoolPath {
	fn is_bool(&self) -> bool;
}

impl BoolPath for TypePath {
	fn is_bool(&self) -> bool {
		self.path.is_ident(ANSWER)
	}
}

#[cfg(test)]
mod tests;
