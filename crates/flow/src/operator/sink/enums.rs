// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::{LayoutColumn, RowLayout};
use reifydb_model::interface::catalog::column::{Column, shown_name};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::{Constraint, TypeConstraint},
		sumtype::SumTypeId,
	},
};

use crate::error::FlowSinkError;

pub fn check_enum_columns(
	view: &str,
	columns: &[Column],
	input: Option<&RowLayout>,
	mut enum_name: impl FnMut(SumTypeId) -> Result<String, ValueError>,
) -> Result<(), ValueError> {
	let Some(input) = input else {
		return Ok(());
	};
	for column in columns {
		let shown = shown_name(&column.name, &column.constraint);
		let declared = declared_enum(&column.constraint);
		let Some(given) = mismatched_column(input, &column.name, shown, declared) else {
			continue;
		};
		let declared = match declared {
			Some(id) => enum_name(id)?,
			None => column.constraint.get_type().to_string(),
		};
		let given = match given.field_type.sumtype {
			Some(id) if given.name != shown => (shown.to_string(), enum_name(id)?),
			_ => (given.name.clone(), given.field_type.value_type.to_string()),
		};
		return Err(FlowSinkError::EnumColumnMismatch {
			view: view.to_string(),
			column: shown.to_string(),
			declared,
			given,
		}
		.into());
	}
	Ok(())
}

pub(crate) fn declared_enum(constraint: &TypeConstraint) -> Option<SumTypeId> {
	match constraint.constraint() {
		Some(Constraint::SumType(id)) => Some(*id),
		_ => None,
	}
}

fn mismatched_column<'a>(
	input: &'a RowLayout,
	stored: &str,
	shown: &str,
	declared: Option<SumTypeId>,
) -> Option<&'a LayoutColumn> {
	let Some(declared) = declared else {
		return input.enum_column(stored);
	};
	match input.position(stored) {
		Some(index) => Some(&input.columns()[index]).filter(|given| given.field_type.sumtype != Some(declared)),
		None => input.last_user_column(shown).filter(|given| given.field_type.sumtype != Some(declared)),
	}
}
