// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_model::{
	error::diagnostic::catalog::{enum_value_expected, sumtype_variant_not_found},
	interface::{
		catalog::sumtype::{Field, SumType, Variant},
		resolved::object::{ObjectColumns, ResolvedObject},
	},
};
use reifydb_rql_compiler::expression::variant::{check_enum, declared_sumtype_id};
use reifydb_rql_expression::{
	AliasExpression, Expression,
	constant::{CastExpression, ConstantExpression, TypeExpression},
	reference::IdentExpression,
};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{ValueError, diagnostic::query::duplicate_field},
	fragment::Fragment,
	return_error,
	value::{Value, sumtype::SumTypeId, value_type::ValueType},
};

use crate::vm::volcano::{
	inline::enum_param::{
		FlatFields, enum_name, enum_name_write, expand_enum_name, param_enum, param_symbol, symbol_scalar,
	},
	query::QueryContext,
};

#[inline]
pub(crate) fn rows_need_sumtype_expansion(rows: &[Vec<AliasExpression>]) -> bool {
	for row in rows {
		for alias_expr in row {
			if matches!(
				alias_expr.expression.as_ref(),
				Expression::Constant(ConstantExpression::None { .. })
					| Expression::Constant(ConstantExpression::Text { .. })
					| Expression::Parameter(_) | Expression::Variable(_)
					| Expression::FieldAccess(_)
			) {
				return true;
			}
		}
	}
	false
}

pub(crate) fn expand_aliases(
	expressions: Vec<Expression>,
	mut expand: impl FnMut(AliasExpression, &mut Vec<AliasExpression>) -> Result<(), ValueError>,
) -> Result<(Vec<Expression>, Vec<Fragment>), ValueError> {
	let mut result = Vec::with_capacity(expressions.len());
	let mut written = Vec::with_capacity(expressions.len());
	let mut expanded = Vec::new();
	for expr in expressions {
		let name = display_label(&expr);
		let Expression::Alias(alias_expr) = expr else {
			result.push(expr);
			written.push(name);
			continue;
		};
		expand(alias_expr, &mut expanded)?;
		written.extend(expanded.iter().map(|_| name.clone()));
		result.extend(expanded.drain(..).map(Expression::Alias));
	}
	Ok((result, written))
}

pub(crate) fn reject_variant_column_clashes(names: &[Fragment], written: &[Fragment]) -> Result<(), ValueError> {
	let mut seen: HashMap<&str, bool> = HashMap::with_capacity(names.len());
	for (name, written) in names.iter().zip(written) {
		let expanded = name.text() != written.text();
		match seen.get_mut(name.text()) {
			Some(earlier_expanded) if expanded || *earlier_expanded => {
				return_error!(duplicate_field(written.clone(), name.text()));
			}
			Some(_) => {}
			None => {
				seen.insert(name.text(), expanded);
			}
		}
	}
	Ok(())
}

pub(crate) fn expand_sumtype_none(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: Option<&ObjectColumns<'_>>,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) -> Result<(), ValueError> {
	let Some(id) = none_sumtype(source, &alias_expr) else {
		return keep_alias(expanded, alias_expr);
	};
	let sumtype = ctx.services.catalog.get_sumtype(txn, id)?;
	let col_name = alias_expr.alias.0.text();
	push_none_columns(source, expanded, col_name, &sumtype, &alias_expr.fragment);
	mark_tag(marks, source, col_name, &sumtype);
	Ok(())
}

fn none_sumtype(source: Option<&ObjectColumns<'_>>, alias_expr: &AliasExpression) -> Option<SumTypeId> {
	match alias_expr.expression.as_ref() {
		Expression::Constant(ConstantExpression::None {
			..
		}) => declared_sumtype_id(source?, alias_expr.alias.0.text()),
		_ => None,
	}
}

fn keep_alias(expanded: &mut Vec<AliasExpression>, alias_expr: AliasExpression) -> Result<(), ValueError> {
	expanded.push(alias_expr);
	Ok(())
}

fn push_none_columns(
	source: Option<&ObjectColumns<'_>>,
	expanded: &mut Vec<AliasExpression>,
	column: &str,
	sumtype: &SumType,
	fragment: &Fragment,
) {
	let build_none = |column: String| AliasExpression {
		alias: IdentExpression(Fragment::internal(column)),
		expression: Box::new(Expression::Constant(ConstantExpression::None {
			fragment: fragment.clone(),
		})),
		fragment: fragment.clone(),
	};
	expanded.push(build_none(tag_column(source, column)));
	for variant in &sumtype.variants {
		for field in &variant.fields {
			expanded.push(build_none(format!(
				"{}_{}_{}",
				column,
				variant.name.to_lowercase(),
				field.name.to_lowercase()
			)));
		}
	}
}

pub(crate) fn expand_sumtype_assignment(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: &ObjectColumns<'_>,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
	fields: &mut FlatFields,
) -> Result<(), ValueError> {
	let mut writer = AssignmentWriter {
		context: ctx,
		source,
		fields,
		expanded,
		marks,
	};
	writer.write(txn, alias_expr)
}

struct AssignmentWriter<'a> {
	context: &'a QueryContext,
	source: &'a ObjectColumns<'a>,
	fields: &'a mut FlatFields,
	expanded: &'a mut Vec<AliasExpression>,
	marks: &'a mut HashMap<String, SumTypeId>,
}

impl AssignmentWriter<'_> {
	fn write(&mut self, rx: &mut Transaction<'_>, alias_expr: AliasExpression) -> Result<(), ValueError> {
		let object = Some(self.source);
		match enum_name_write(self.context, object, &alias_expr)? {
			Some(named) => self.write_name(rx, named, alias_expr),
			None => self.write_param(rx, alias_expr),
		}
	}

	fn write_name(
		&mut self,
		rx: &mut Transaction<'_>,
		(id, name): (SumTypeId, Fragment),
		alias_expr: AliasExpression,
	) -> Result<(), ValueError> {
		let fields = self.fields.remove(alias_expr.alias.0.text()).unwrap_or_default();
		expand_enum_name(self.context, rx, self.source, id, name, alias_expr, fields, self.expanded, self.marks)
	}

	fn write_param(&mut self, rx: &mut Transaction<'_>, alias_expr: AliasExpression) -> Result<(), ValueError> {
		let object = Some(self.source);
		if let Some(alias_expr) =
			expand_enum_param(self.context, rx, object, alias_expr, self.expanded, self.marks)?
		{
			expand_sumtype_none(self.context, rx, object, alias_expr, self.expanded, self.marks)?;
		}
		Ok(())
	}
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn push_all_variant_columns(
	source: &ObjectColumns<'_>,
	field_types: Option<&ObjectColumns<'_>>,
	col_name: &str,
	sumtype: &SumType,
	variant: usize,
	given: HashMap<String, Expression>,
	fragment: &Fragment,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) {
	let object = Some(source);
	let tag = sumtype.variants[variant].tag;
	let alias = tag_alias(object, col_name, tag, fragment);
	expanded.push(alias);
	mark_tag(marks, object, col_name, sumtype);
	let mut columns = VariantColumns {
		sumtype_column: col_name,
		field_types,
		fragment,
		chosen: variant,
		given,
		expanded,
	};
	let variants = sumtype.variants.iter();
	for (index, variant) in variants.enumerate() {
		columns.push_variant(index, variant);
	}
}

struct VariantColumns<'a> {
	sumtype_column: &'a str,
	field_types: Option<&'a ObjectColumns<'a>>,
	fragment: &'a Fragment,
	chosen: usize,
	given: HashMap<String, Expression>,
	expanded: &'a mut Vec<AliasExpression>,
}

impl VariantColumns<'_> {
	fn push_variant(&mut self, index: usize, variant: &Variant) {
		for field in &variant.fields {
			self.push_field(index, variant, field);
		}
	}

	fn push_field(&mut self, index: usize, variant: &Variant, field: &Field) {
		let field_name = field.name.to_lowercase();
		let value = self.take_value(index, &field_name);
		let column = self.name_column(variant, &field_name);
		let stored = cast_to_stored_type(self.field_types, &column, value, self.fragment);
		let alias = build_alias(column, stored, self.fragment);
		self.expanded.push(alias);
	}

	fn take_value(&mut self, index: usize, field_name: &str) -> Expression {
		match (index == self.chosen).then(|| self.given.remove(field_name)).flatten() {
			Some(expression) => expression,
			None => Expression::Constant(ConstantExpression::None {
				fragment: self.fragment.clone(),
			}),
		}
	}

	fn name_column(&self, variant: &Variant, field_name: &str) -> String {
		format!("{}_{}_{}", self.sumtype_column, variant.name.to_lowercase(), field_name)
	}
}

fn build_alias(column: String, expression: Expression, fragment: &Fragment) -> AliasExpression {
	AliasExpression {
		expression: Box::new(expression),
		alias: IdentExpression(Fragment::internal(column)),
		fragment: fragment.clone(),
	}
}

fn mark_tag(
	marks: &mut HashMap<String, SumTypeId>,
	source: Option<&ObjectColumns<'_>>,
	col_name: &str,
	sumtype: &SumType,
) {
	marks.insert(tag_column(source, col_name), sumtype.id);
}

fn tag_column(source: Option<&ObjectColumns<'_>>, col_name: &str) -> String {
	match source.map(|source| source.object()) {
		Some(ResolvedObject::Series(_)) if col_name == "tag" => col_name.to_string(),
		_ => format!("{col_name}_tag"),
	}
}

fn tag_alias(source: Option<&ObjectColumns<'_>>, col_name: &str, tag: u8, fragment: &Fragment) -> AliasExpression {
	let column = tag_column(source, col_name);
	let constant = tag_constant(tag);
	let stored = match source.map(|source| source.object()) {
		Some(ResolvedObject::Series(_)) if column == col_name => {
			cast_to(ValueType::Uint8, false, constant, fragment)
		}
		_ => cast_to_stored_type(source, &column, constant, fragment),
	};
	build_alias(column, stored, fragment)
}

fn tag_constant(tag: u8) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(tag.to_string()),
	})
}

fn cast_to_stored_type(
	source: Option<&ObjectColumns<'_>>,
	col_name: &str,
	expression: Expression,
	fragment: &Fragment,
) -> Expression {
	match source.and_then(|source| source.find(col_name)) {
		Some(column) => {
			let constraint = &column.constraint;
			cast_to(constraint.get_type(), constraint.is_optional(), expression, fragment)
		}
		None => expression,
	}
}

fn cast_to(ty: ValueType, optional: bool, expression: Expression, fragment: &Fragment) -> Expression {
	Expression::Cast(CastExpression {
		fragment: fragment.clone(),
		expression: Box::new(expression),
		to: TypeExpression {
			fragment: Fragment::internal(ty.to_string()),
			ty,
			optional,
			constraint: None,
		},
	})
}

pub(crate) fn resolve_series_tag_name(
	ctx: &Arc<QueryContext>,
	txn: &mut Transaction<'_>,
	sumtype: &SumType,
	alias_expr: AliasExpression,
) -> Result<AliasExpression, ValueError> {
	let Some(variant) = enum_name(ctx, alias_expr.expression.as_ref())? else {
		return Ok(alias_expr);
	};
	let r#enum = param_enum(ctx, alias_expr.expression.as_ref())?;
	check_enum(&ctx.services.catalog, txn, sumtype, r#enum.as_deref(), &variant, "tag")?;
	let Some(tag) = sumtype.variants.iter().find(|v| v.name.eq_ignore_ascii_case(variant.text())).map(|v| v.tag)
	else {
		return_error!(sumtype_variant_not_found(variant, &sumtype.name));
	};
	Ok(AliasExpression {
		alias: alias_expr.alias,
		expression: Box::new(Expression::Constant(ConstantExpression::Number {
			fragment: Fragment::internal(tag.to_string()),
		})),
		fragment: alias_expr.fragment,
	})
}

pub(crate) fn expand_enum_param(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: Option<&ObjectColumns<'_>>,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) -> Result<Option<AliasExpression>, ValueError> {
	let Some(param) = read_declared_param(ctx, source, &alias_expr)? else {
		return keep_unexpanded(alias_expr);
	};
	let Value::None {
		..
	} = param.value
	else {
		return refuse_param(ctx, txn, param, &alias_expr);
	};
	let none = none_alias(alias_expr);
	expand_sumtype_none(ctx, txn, source, none, expanded, marks)?;
	Ok(None)
}

struct DeclaredParam {
	id: SumTypeId,
	value: Value,
}

fn read_declared_param(
	context: &QueryContext,
	source: Option<&ObjectColumns<'_>>,
	alias_expr: &AliasExpression,
) -> Result<Option<DeclaredParam>, ValueError> {
	let (Some(source), Some(symbol)) = (source, param_symbol(alias_expr.expression.as_ref())) else {
		return Ok(None);
	};
	let Some(id) = declared_sumtype_id(source, alias_expr.alias.0.text()) else {
		return Ok(None);
	};
	let Some(value) = symbol_scalar(context, symbol)? else {
		return Ok(None);
	};
	Ok(Some(DeclaredParam {
		id,
		value,
	}))
}

fn keep_unexpanded(alias_expr: AliasExpression) -> Result<Option<AliasExpression>, ValueError> {
	Ok(Some(alias_expr))
}

fn refuse_param(
	context: &QueryContext,
	rx: &mut Transaction<'_>,
	param: DeclaredParam,
	alias_expr: &AliasExpression,
) -> Result<Option<AliasExpression>, ValueError> {
	let sumtype = context.services.catalog.get_sumtype(rx, param.id)?;
	let fragment = alias_expr.expression.full_fragment_owned();
	return_error!(enum_value_expected(fragment, alias_expr.alias.0.text(), &sumtype.name, param.value.get_type()))
}

fn none_alias(alias_expr: AliasExpression) -> AliasExpression {
	AliasExpression {
		expression: Box::new(Expression::Constant(ConstantExpression::None {
			fragment: alias_expr.fragment.clone(),
		})),
		..alias_expr
	}
}
