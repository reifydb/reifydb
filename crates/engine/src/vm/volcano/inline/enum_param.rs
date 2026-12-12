// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::{
	error::diagnostic::catalog::{enum_field_missing, enum_field_of_other_variant},
	expression::{AliasExpression, Expression, constant::ConstantExpression, reference::ParameterExpression},
	interface::resolved::object::ResolvedObject,
};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::expression::variant::{EnumOperand, check_enum, declared_sumtype_id, variant_by_name};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, sumtype::SumTypeId},
};

use crate::vm::volcano::{inline::sumtype::push_all_variant_columns, query::QueryContext};

pub(crate) fn param_symbol(expression: &Expression) -> Option<&str> {
	match expression {
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => Some(fragment.text().strip_prefix('$').unwrap_or(fragment.text())),
		Expression::Variable(variable) => Some(variable.name()),
		_ => None,
	}
}

pub(crate) fn symbol_scalar(ctx: &QueryContext, name: &str) -> Result<Option<Value>, ValueError> {
	let Some((value, _)) = ctx.symbols.get(name).and_then(Variable::as_scalar) else {
		return Ok(None);
	};
	let mut value = value.clone();
	while let Value::Any(inner) = value {
		value = *inner;
	}
	Ok(Some(value))
}

fn operand_scalar(ctx: &QueryContext, expression: &Expression) -> Result<Option<Value>, ValueError> {
	if let Some(symbol) = param_symbol(expression) {
		return symbol_scalar(ctx, symbol);
	}
	let Expression::FieldAccess(access) = expression else {
		return Ok(None);
	};
	let Expression::Variable(variable) = access.object.as_ref() else {
		return Ok(None);
	};
	let Some((layout, rows)) = ctx.symbols.get(variable.name()).and_then(Variable::as_rows) else {
		return Ok(None);
	};
	let tag = format!("{}_tag", access.field.text());
	let Some((column, row)) = layout.columns().iter().find(|column| column.name == tag).zip(rows.first()) else {
		return Ok(None);
	};
	let Some(id) = column.field_type.sumtype else {
		return Ok(None);
	};
	ctx.symbols.enum_variant(id, &row.value(column.slot), &column.name)
}

pub(crate) type FlatFields = HashMap<String, Vec<AliasExpression>>;

pub(crate) fn param_enum(ctx: &QueryContext, expression: &Expression) -> Result<Option<String>, ValueError> {
	match operand_scalar(ctx, expression)? {
		Some(Value::Enum(value, _)) => Ok(Some(value.r#enum)),
		_ => Ok(None),
	}
}

pub(crate) fn enum_operand(ctx: &QueryContext, expression: &Expression) -> Result<EnumOperand, ValueError> {
	if let Expression::Constant(ConstantExpression::Text {
		fragment,
	}) = expression
	{
		return Ok(EnumOperand::Name(fragment.clone(), None));
	}
	let fragment = expression.full_fragment_owned();
	Ok(match operand_scalar(ctx, expression)? {
		Some(Value::Utf8(name)) => EnumOperand::Name(fragment.with_text(name), None),
		Some(Value::Enum(value, _)) => EnumOperand::Name(fragment.with_text(value.variant), Some(value.r#enum)),
		Some(Value::None {
			..
		}) => EnumOperand::None(fragment),
		Some(other) => EnumOperand::Typed(fragment, other.get_type()),
		None => EnumOperand::Other,
	})
}

pub(crate) fn enum_name(ctx: &QueryContext, expression: &Expression) -> Result<Option<Fragment>, ValueError> {
	if let Expression::Constant(ConstantExpression::Text {
		fragment,
	}) = expression
	{
		return Ok(Some(fragment.clone()));
	}
	match operand_scalar(ctx, expression)? {
		Some(Value::Utf8(name)) => Ok(Some(expression.full_fragment_owned().with_text(name))),
		Some(Value::Enum(value, _)) => Ok(Some(expression.full_fragment_owned().with_text(value.variant))),
		_ => Ok(None),
	}
}

pub(crate) fn enum_name_write(
	ctx: &QueryContext,
	source: Option<&ResolvedObject>,
	alias_expr: &AliasExpression,
) -> Result<Option<(SumTypeId, Fragment)>, ValueError> {
	let Some(id) = source.and_then(|source| declared_sumtype_id(source, alias_expr.alias.0.text())) else {
		return Ok(None);
	};
	Ok(enum_name(ctx, alias_expr.expression.as_ref())?.map(|name| (id, name)))
}

pub(crate) fn take_flat_fields<T>(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: Option<&ResolvedObject>,
	items: Vec<T>,
	alias: impl Fn(&T) -> Option<&AliasExpression>,
	into_alias: impl Fn(T) -> AliasExpression,
) -> Result<(Vec<T>, FlatFields), ValueError> {
	let mut owners = HashMap::new();
	for alias_expr in items.iter().filter_map(&alias) {
		let Some((id, _)) = enum_name_write(ctx, source, alias_expr)? else {
			continue;
		};
		let col_name = alias_expr.alias.0.text();
		for variant in &ctx.services.catalog.get_sumtype(txn, id)?.variants {
			for field in &variant.fields {
				owners.insert(
					format!(
						"{}_{}_{}",
						col_name,
						variant.name.to_lowercase(),
						field.name.to_lowercase()
					),
					col_name.to_string(),
				);
			}
		}
	}
	let mut fields = FlatFields::new();
	if owners.is_empty() {
		return Ok((items, fields));
	}
	let (taken, kept): (Vec<T>, Vec<T>) = items
		.into_iter()
		.partition(|item| alias(item).is_some_and(|alias_expr| owners.contains_key(alias_expr.alias.0.text())));
	for alias_expr in taken.into_iter().map(into_alias) {
		fields.entry(owners[alias_expr.alias.0.text()].clone()).or_default().push(alias_expr);
	}
	Ok((kept, fields))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn expand_enum_name(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: &ResolvedObject,
	id: SumTypeId,
	name: Fragment,
	alias_expr: AliasExpression,
	fields: Vec<AliasExpression>,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) -> Result<(), ValueError> {
	let sumtype = ctx.services.catalog.get_sumtype(txn, id)?;
	let col_name = alias_expr.alias.0.text();
	let r#enum = param_enum(ctx, alias_expr.expression.as_ref())?;
	check_enum(&ctx.services.catalog, txn, &sumtype, r#enum.as_deref(), &name, col_name)?;
	let variant = variant_by_name(&sumtype, &name)?;
	let chosen = &sumtype.variants[variant];
	let prefix = format!("{}_{}_", col_name, chosen.name.to_lowercase());
	let mut given = HashMap::new();
	for field in fields {
		match field
			.alias
			.0
			.text()
			.strip_prefix(&prefix)
			.filter(|field_name| chosen.fields.iter().any(|f| f.name.eq_ignore_ascii_case(field_name)))
		{
			Some(field_name) => {
				given.insert(field_name.to_string(), *field.expression);
			}
			None if is_none_value(ctx, field.expression.as_ref())? => {}
			None => return_error!(enum_field_of_other_variant(
				field.alias.0.clone(),
				col_name,
				&chosen.name
			)),
		}
	}
	if let Some(missing) = chosen
		.fields
		.iter()
		.find(|f| !f.field_type.is_optional() && !given.contains_key(&f.name.to_lowercase()))
	{
		return_error!(enum_field_missing(
			name,
			col_name,
			&chosen.name.to_lowercase(),
			&missing.name.to_lowercase()
		));
	}
	push_all_variant_columns(
		source,
		ctx.source.is_none().then_some(source),
		col_name,
		&sumtype,
		variant,
		given,
		&alias_expr.fragment,
		expanded,
		marks,
	);
	Ok(())
}

fn is_none_value(ctx: &QueryContext, expression: &Expression) -> Result<bool, ValueError> {
	if matches!(expression, Expression::Constant(ConstantExpression::None { .. })) {
		return Ok(true);
	}
	match param_symbol(expression) {
		Some(symbol) => Ok(matches!(symbol_scalar(ctx, symbol)?, Some(Value::None { .. }))),
		None => Ok(false),
	}
}
