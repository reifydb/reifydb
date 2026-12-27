// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	collect::{CollectedField, collect_fields},
	compiler::compiler::{Budget, CompilerError, LEVELS_MAX, plan::MetaField, selections_of},
	schema::TypeId,
	values::{InputValue, Runnable, coerce::coerce_arguments},
};

pub(crate) fn meta_field(
	query: &Runnable<'_>,
	budget: &mut Budget,
	parent: TypeId,
	field: &CollectedField<'_>,
	levels: usize,
) -> Result<MetaField, CompilerError> {
	let first = field.fields[0];
	if levels > LEVELS_MAX {
		return Err(CompilerError::TooManyLevels {
			max: LEVELS_MAX,
			pos: first.pos,
		});
	}
	budget.take_meta_field(first.pos)?;
	let name = &first.node.name.node.0;
	let entry = query.schema().field(parent, name).expect("the checks accept only known fields");
	let arguments =
		coerce_arguments(query, &first.node.arguments, &entry.arguments, first.pos).map_err(|error| {
			CompilerError::WrongValue {
				expected: error.expected,
				pos: error.pos,
			}
		})?;
	let ty = query.schema().find(&entry.ty.name.0).expect("introspection uses only known types");
	let fields = match first.node.selection_set {
		Some(_) => collect_fields(query, ty, &selections_of(field))
			.iter()
			.map(|inner| meta_field(query, budget, ty, inner, levels + 1))
			.collect::<Result<_, _>>()?,
		None => Vec::new(),
	};
	Ok(MetaField {
		key: field.key.to_string(),
		name: name.clone(),
		type_name: arguments.iter().find_map(|(name, value)| match value {
			InputValue::String(text) if name == "name" => Some(text.clone()),
			_ => None,
		}),
		include_deprecated: arguments
			.iter()
			.any(|(name, value)| name == "includeDeprecated" && *value == InputValue::Boolean(true)),
		fields,
	})
}
