// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::{
	error::diagnostic::catalog::{enum_field_missing, enum_field_of_other_variant},
	interface::{
		catalog::sumtype::{SumType, Variant},
		resolved::object::ResolvedObject,
	},
};
use reifydb_rql_compiler::expression::variant::{EnumOperand, check_enum, declared_sumtype_id, variant_by_name};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::{
	AliasExpression, Expression,
	constant::ConstantExpression,
	reference::{FieldAccessExpression, ParameterExpression},
};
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
	field_scalar(ctx, access)
}

fn field_scalar(context: &QueryContext, access: &FieldAccessExpression) -> Result<Option<Value>, ValueError> {
	let Expression::Variable(variable) = access.object.as_ref() else {
		return Ok(None);
	};
	let Some((layout, rows)) = context.symbols.get(variable.name()).and_then(Variable::as_rows) else {
		return Ok(None);
	};
	let tag = format!("{}_tag", access.field.text());
	let Some((column, row)) = layout.columns().iter().find(|column| column.name == tag).zip(rows.first()) else {
		return Ok(None);
	};
	let Some(id) = column.field_type.sumtype else {
		return Ok(None);
	};
	context.symbols.enum_variant(id, &row.value(column.slot), &column.name)
}

pub(crate) type FlatFields = HashMap<String, Vec<AliasExpression>>;

pub(crate) fn param_enum(ctx: &QueryContext, expression: &Expression) -> Result<Option<String>, ValueError> {
	let value = operand_scalar(ctx, expression)?;
	let declared = declared_enum(value);
	Ok(declared)
}

fn declared_enum(value: Option<Value>) -> Option<String> {
	match value {
		Some(Value::Enum(value, _)) => Some(value.r#enum),
		_ => None,
	}
}

pub(crate) fn enum_operand(ctx: &QueryContext, expression: &Expression) -> Result<EnumOperand, ValueError> {
	if let Expression::Constant(ConstantExpression::Text {
		fragment,
	}) = expression
	{
		return literal_operand(fragment);
	}
	let fragment = expression.full_fragment_owned();
	let value = operand_scalar(ctx, expression)?;
	let operand = describe_operand(fragment, value);
	Ok(operand)
}

fn literal_operand(fragment: &Fragment) -> Result<EnumOperand, ValueError> {
	Ok(EnumOperand::Name(fragment.clone(), None))
}

fn describe_operand(fragment: Fragment, value: Option<Value>) -> EnumOperand {
	match value {
		Some(Value::Utf8(name)) => EnumOperand::Name(fragment.with_text(name), None),
		Some(Value::Enum(value, _)) => EnumOperand::Name(fragment.with_text(value.variant), Some(value.r#enum)),
		Some(Value::None {
			..
		}) => EnumOperand::None(fragment),
		Some(other) => EnumOperand::Typed(fragment, other.get_type()),
		None => EnumOperand::Other,
	}
}

pub(crate) fn enum_name(ctx: &QueryContext, expression: &Expression) -> Result<Option<Fragment>, ValueError> {
	if let Expression::Constant(ConstantExpression::Text {
		fragment,
	}) = expression
	{
		return literal_name(fragment);
	}
	let value = operand_scalar(ctx, expression)?;
	let name = variant_name(expression, value);
	Ok(name)
}

fn literal_name(fragment: &Fragment) -> Result<Option<Fragment>, ValueError> {
	Ok(Some(fragment.clone()))
}

fn variant_name(expression: &Expression, value: Option<Value>) -> Option<Fragment> {
	match value {
		Some(Value::Utf8(name)) => Some(expression.full_fragment_owned().with_text(name)),
		Some(Value::Enum(value, _)) => Some(expression.full_fragment_owned().with_text(value.variant)),
		_ => None,
	}
}

pub(crate) fn enum_name_write(
	ctx: &QueryContext,
	source: Option<&ResolvedObject>,
	alias_expr: &AliasExpression,
) -> Result<Option<(SumTypeId, Fragment)>, ValueError> {
	let column = alias_expr.alias.0.text();
	let Some(id) = declared_id(source, column) else {
		return Ok(None);
	};
	let name = enum_name(ctx, &alias_expr.expression)?;
	let write = named_write(id, name);
	Ok(write)
}

fn declared_id(source: Option<&ResolvedObject>, column: &str) -> Option<SumTypeId> {
	declared_sumtype_id(source?, column)
}

fn named_write(id: SumTypeId, name: Option<Fragment>) -> Option<(SumTypeId, Fragment)> {
	Some((id, name?))
}

pub(crate) fn take_flat_fields<T>(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: Option<&ResolvedObject>,
	items: Vec<T>,
	alias: impl Fn(&T) -> Option<&AliasExpression>,
	into_alias: impl Fn(T) -> AliasExpression,
) -> Result<(Vec<T>, FlatFields), ValueError> {
	let mut owners = FieldOwners::new(ctx, source);
	let aliases = items.iter();
	let aliases = aliases.filter_map(&alias);
	for alias_expr in aliases {
		owners.collect(txn, alias_expr)?;
	}
	if owners.columns.is_empty() {
		return keep_items(items);
	}
	let (taken, kept) = owners.split_items(items, alias);
	let taken = taken.into_iter();
	let taken = taken.map(into_alias);
	let fields = owners.group_fields(taken);
	Ok((kept, fields))
}

fn keep_items<T>(items: Vec<T>) -> Result<(Vec<T>, FlatFields), ValueError> {
	Ok((items, FlatFields::new()))
}

struct FieldOwners<'a> {
	context: &'a QueryContext,
	source: Option<&'a ResolvedObject>,
	columns: HashMap<String, String>,
}

impl<'a> FieldOwners<'a> {
	fn new(context: &'a QueryContext, source: Option<&'a ResolvedObject>) -> Self {
		Self {
			context,
			source,
			columns: HashMap::new(),
		}
	}

	fn collect(&mut self, rx: &mut Transaction<'_>, alias_expr: &AliasExpression) -> Result<(), ValueError> {
		let Some((id, _)) = enum_name_write(self.context, self.source, alias_expr)? else {
			return Ok(());
		};
		let sumtype = self.context.services.catalog.get_sumtype(rx, id)?;
		let column = alias_expr.alias.0.text();
		self.add_fields(column, &sumtype);
		Ok(())
	}

	fn add_fields(&mut self, column: &str, sumtype: &SumType) {
		for variant in &sumtype.variants {
			for field in &variant.fields {
				self.columns.insert(
					format!(
						"{}_{}_{}",
						column,
						variant.name.to_lowercase(),
						field.name.to_lowercase()
					),
					column.to_string(),
				);
			}
		}
	}

	fn split_items<T, A>(&self, items: Vec<T>, alias: A) -> (Vec<T>, Vec<T>)
	where
		A: Fn(&T) -> Option<&AliasExpression>,
	{
		items.into_iter().partition(|item| alias(item).is_some_and(|alias_expr| self.is_owned(alias_expr)))
	}

	fn is_owned(&self, alias_expr: &AliasExpression) -> bool {
		self.columns.contains_key(alias_expr.alias.0.text())
	}

	fn group_fields<I>(&self, taken: I) -> FlatFields
	where
		I: Iterator<Item = AliasExpression>,
	{
		let mut fields = FlatFields::new();
		for alias_expr in taken {
			let column = self.columns[alias_expr.alias.0.text()].clone();
			fields.entry(column).or_default().push(alias_expr);
		}
		fields
	}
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
	let declared = param_enum(ctx, &alias_expr.expression)?;
	let declared = declared.as_deref();
	check_enum(&ctx.services.catalog, txn, &sumtype, declared, &name, col_name)?;
	let variant = variant_by_name(&sumtype, &name)?;
	let chosen = ChosenVariant {
		column: col_name,
		variant: &sumtype.variants[variant],
	};
	let given = chosen.take_given(ctx, fields)?;
	chosen.require_fields(name, &given)?;
	let field_types = stored_types(ctx, source);
	push_all_variant_columns(
		source,
		field_types,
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

fn stored_types<'a>(context: &QueryContext, source: &'a ResolvedObject) -> Option<&'a ResolvedObject> {
	context.source.is_none().then_some(source)
}

struct ChosenVariant<'a> {
	column: &'a str,
	variant: &'a Variant,
}

impl ChosenVariant<'_> {
	fn take_given(
		&self,
		context: &QueryContext,
		fields: Vec<AliasExpression>,
	) -> Result<HashMap<String, Expression>, ValueError> {
		let prefix = format!("{}_{}_", self.column, self.variant.name.to_lowercase());
		let mut given = HashMap::new();
		for field in fields {
			match field.alias.0.text().strip_prefix(&prefix).filter(|field_name| {
				self.variant.fields.iter().any(|f| f.name.eq_ignore_ascii_case(field_name))
			}) {
				Some(field_name) => {
					given.insert(field_name.to_string(), *field.expression);
				}
				None if is_none_value(context, field.expression.as_ref())? => {}
				None => return_error!(enum_field_of_other_variant(
					field.alias.0.clone(),
					self.column,
					&self.variant.name
				)),
			}
		}
		Ok(given)
	}

	fn require_fields(&self, name: Fragment, given: &HashMap<String, Expression>) -> Result<(), ValueError> {
		if let Some(missing) = self
			.variant
			.fields
			.iter()
			.find(|f| !f.field_type.is_optional() && !given.contains_key(&f.name.to_lowercase()))
		{
			return_error!(enum_field_missing(
				name,
				self.column,
				&self.variant.name.to_lowercase(),
				&missing.name.to_lowercase()
			));
		}
		Ok(())
	}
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
