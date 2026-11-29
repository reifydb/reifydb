// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	FnArg::{self, Typed},
	Type::Path,
};

use crate::rule::{Function, position::Line};

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	if function.signature_owner.is_trait() {
		return Vec::new();
	}
	let has_bool = function.signature.inputs.iter().any(Flag::is_bool);
	match has_bool {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

trait Flag {
	fn is_bool(&self) -> bool;
}

impl Flag for FnArg {
	fn is_bool(&self) -> bool {
		let Typed(typed) = self else {
			return false;
		};
		let Path(path) = typed.ty.as_ref() else {
			return false;
		};
		path.qself.is_none() && path.path.is_ident("bool")
	}
}

#[cfg(test)]
mod tests;
