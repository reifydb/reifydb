// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::operator_with::{Emit, LookupWith};
use reifydb_rql_frontend::ast::ast::query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::{
	duration::{DurationBound, compile_duration},
	plan::logical::{
		Compiler,
		operator_with::{boolean, entries, exact_or_default, literal, literal_boolean, unknown_key},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_lookup_with(with: Option<&AstOperatorWith<'bump>>) -> Result<LookupWith, ValueError> {
		let mut lookup = LookupWith::default();
		let mut exact = None;
		let mut forget_key = None;
		for entry in entries(with) {
			match entry.key.word() {
				Some("drop") => lookup.drop = Some(compile_lookup_left_span(entry)?),
				Some("forget") => {
					lookup.forget = Some(compile_lookup_left_span(entry)?);
					forget_key = Some(entry.key.fragment());
				}
				Some("emit") => lookup.emit = compile_lookup_emit(entry)?,
				Some("exact") => exact = Some((boolean(entry)?, entry)),
				_ => return Err(unknown_key(entry, "drop, forget, emit, or exact")),
			}
		}
		lookup.exact = exact_or_default(exact, lookup.emit)?;
		if let Err(mut err) = lookup.check_forget() {
			if let Some(fragment) = forget_key {
				err.with_fragment(fragment);
			}
			return Err(err);
		}
		Ok(lookup)
	}
}

fn compile_lookup_emit(entry: &AstOperatorWithEntry<'_>) -> Result<Emit, ValueError> {
	let token = literal(entry)?;
	match literal_boolean(token) {
		Some(on) => Ok(Emit::from(on)),
		None => Ok(Emit::After(compile_duration(token, DurationBound::Positive, "the 'emit' option")?)),
	}
}

fn compile_lookup_left_span(entry: &AstOperatorWithEntry<'_>) -> Result<Duration, ValueError> {
	let Some(AstOperatorWithValue::Block(sides)) = &entry.value else {
		return Err(unknown_key(entry, "a block such as { left: 10s }"));
	};
	let mut left = None;
	for side in sides {
		match side.key.word() {
			Some("left") => {
				left = Some(compile_duration(
					literal(side)?,
					DurationBound::Positive,
					"the 'left' side",
				)?);
			}
			_ => return Err(unknown_key(side, "'left'")),
		}
	}
	left.ok_or_else(|| unknown_key(entry, "'left'"))
}

#[cfg(test)]
mod tests;
