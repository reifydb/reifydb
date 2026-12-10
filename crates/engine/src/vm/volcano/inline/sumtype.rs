// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::{
	error::diagnostic::{
		catalog::{enum_value_expected, sumtype_variant_not_found},
		query::duplicate_field,
	},
	expression::{
		AliasExpression, Expression,
		constant::{CastExpression, ConstantExpression, TypeExpression},
		name::display_label,
		reference::IdentExpression,
	},
	interface::{catalog::sumtype::SumType, resolved::object::ResolvedObject},
};
use reifydb_rql::expression::variant::{check_enum, declared_sumtype_id};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, sumtype::SumTypeId},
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
	for (index, name) in names.iter().enumerate() {
		let expanded = name.text() != written[index].text();
		if names[..index].iter().zip(written).any(|(earlier, earlier_written)| {
			earlier.text() == name.text() && (expanded || earlier.text() != earlier_written.text())
		}) {
			return_error!(duplicate_field(written[index].clone(), name.text()));
		}
	}
	Ok(())
}

pub(crate) fn expand_sumtype_none(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: Option<&ResolvedObject>,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) -> Result<(), ValueError> {
	let col_name = alias_expr.alias.0.text();
	let is_none = matches!(alias_expr.expression.as_ref(), Expression::Constant(ConstantExpression::None { .. }));
	let declared = source.and_then(|source| declared_sumtype_id(source, col_name));

	let (true, Some(id)) = (is_none, declared) else {
		expanded.push(alias_expr);
		return Ok(());
	};

	let sumtype = ctx.services.catalog.get_sumtype(txn, id)?;
	let fragment = alias_expr.fragment.clone();
	let none = || {
		Box::new(Expression::Constant(ConstantExpression::None {
			fragment: fragment.clone(),
		}))
	};

	expanded.push(AliasExpression {
		alias: IdentExpression(Fragment::internal(format!("{col_name}_tag"))),
		expression: none(),
		fragment: fragment.clone(),
	});
	mark_tag(marks, col_name, &sumtype);
	for variant in &sumtype.variants {
		for field in &variant.fields {
			let phys_col_name =
				format!("{}_{}_{}", col_name, variant.name.to_lowercase(), field.name.to_lowercase());
			expanded.push(AliasExpression {
				alias: IdentExpression(Fragment::internal(phys_col_name)),
				expression: none(),
				fragment: fragment.clone(),
			});
		}
	}

	Ok(())
}

pub(crate) fn expand_sumtype_assignment(
	ctx: &QueryContext,
	txn: &mut Transaction<'_>,
	source: &ResolvedObject,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
	fields: &mut FlatFields,
) -> Result<(), ValueError> {
	if let Some((id, name)) = enum_name_write(ctx, Some(source), &alias_expr)? {
		let fields = fields.remove(alias_expr.alias.0.text()).unwrap_or_default();
		return expand_enum_name(ctx, txn, source, id, name, alias_expr, fields, expanded, marks);
	}
	if let Some(alias_expr) = expand_enum_param(ctx, txn, Some(source), alias_expr, expanded, marks)? {
		expanded.push(alias_expr);
	}
	Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn push_all_variant_columns(
	source: &ResolvedObject,
	field_types: Option<&ResolvedObject>,
	col_name: &str,
	sumtype: &SumType,
	variant: usize,
	mut given: HashMap<String, Expression>,
	fragment: &Fragment,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) {
	expanded.push(tag_alias(Some(source), col_name, sumtype.variants[variant].tag, fragment));
	mark_tag(marks, col_name, sumtype);
	for (index, v) in sumtype.variants.iter().enumerate() {
		for field in &v.fields {
			let field_name = field.name.to_lowercase();
			let value = match (index == variant).then(|| given.remove(&field_name)).flatten() {
				Some(expr) => expr,
				None => Expression::Constant(ConstantExpression::None {
					fragment: fragment.clone(),
				}),
			};
			let phys_col_name = format!("{}_{}_{}", col_name, v.name.to_lowercase(), field_name);
			expanded.push(AliasExpression {
				expression: Box::new(cast_to_stored_type(field_types, &phys_col_name, value, fragment)),
				alias: IdentExpression(Fragment::internal(phys_col_name)),
				fragment: fragment.clone(),
			});
		}
	}
}

fn mark_tag(marks: &mut HashMap<String, SumTypeId>, col_name: &str, sumtype: &SumType) {
	marks.insert(format!("{col_name}_tag"), sumtype.id);
}

fn tag_alias(source: Option<&ResolvedObject>, col_name: &str, tag: u8, fragment: &Fragment) -> AliasExpression {
	let tag_col_name = format!("{}_tag", col_name);
	let constant = Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(tag.to_string()),
	});
	AliasExpression {
		expression: Box::new(cast_to_stored_type(source, &tag_col_name, constant, fragment)),
		alias: IdentExpression(Fragment::internal(tag_col_name)),
		fragment: fragment.clone(),
	}
}

fn cast_to_stored_type(
	source: Option<&ResolvedObject>,
	col_name: &str,
	expression: Expression,
	fragment: &Fragment,
) -> Expression {
	match source.and_then(|source| source.columns().iter().find(|c| c.name == col_name)) {
		Some(column) => Expression::Cast(CastExpression {
			fragment: fragment.clone(),
			expression: Box::new(expression),
			to: TypeExpression {
				fragment: Fragment::internal(column.constraint.get_type().to_string()),
				ty: column.constraint.get_type(),
				optional: column.constraint.is_optional(),
				constraint: None,
			},
		}),
		None => expression,
	}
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
	source: Option<&ResolvedObject>,
	alias_expr: AliasExpression,
	expanded: &mut Vec<AliasExpression>,
	marks: &mut HashMap<String, SumTypeId>,
) -> Result<Option<AliasExpression>, ValueError> {
	let col_name = alias_expr.alias.0.text().to_string();
	let (Some(source), Some(symbol)) = (source, param_symbol(alias_expr.expression.as_ref())) else {
		return Ok(Some(alias_expr));
	};
	let Some(declared) = declared_sumtype_id(source, &col_name) else {
		return Ok(Some(alias_expr));
	};
	let Some(value) = symbol_scalar(ctx, symbol)? else {
		return Ok(Some(alias_expr));
	};
	match value {
		Value::None {
			..
		} => {
			let none = AliasExpression {
				expression: Box::new(Expression::Constant(ConstantExpression::None {
					fragment: alias_expr.fragment.clone(),
				})),
				..alias_expr
			};
			expand_sumtype_none(ctx, txn, Some(source), none, expanded, marks)?;
			Ok(None)
		}
		other => {
			let sumtype = ctx.services.catalog.get_sumtype(txn, declared)?;
			let fragment = alias_expr.expression.full_fragment_owned();
			return_error!(enum_value_expected(fragment, &col_name, &sumtype.name, other.get_type()))
		}
	}
}
