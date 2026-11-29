// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{Function, position::Line};

const LIMIT: usize = 4;

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	if function.has_fixed_signature() {
		return Vec::new();
	}
	let is_wide = function.signature.inputs.len() > LIMIT;
	match is_wide {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

#[cfg(test)]
mod tests;
