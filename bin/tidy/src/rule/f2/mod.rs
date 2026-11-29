// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{Function, position::Line};

const LIMIT: usize = 60;

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	let Some(body) = function.body else {
		return Vec::new();
	};
	let span = body.brace_token.span;
	let opened = Line::from(span.open().start());
	let closed = Line::from(span.close().start());
	let is_long = closed.number().saturating_sub(opened.number()).saturating_sub(1) > LIMIT;
	match is_long {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

#[cfg(test)]
mod tests;
