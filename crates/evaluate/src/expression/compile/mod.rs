// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::{
	expression::reference::VariableExpression,
	value::column::{
		arith::{length_mismatch, option::binary_op_unwrap_option},
		cast::error::CastError,
		factory,
	},
};
use reifydb_value::{
	error::{BinaryOp, IntoDiagnostic, RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::{Constraint, TypeConstraint, precision::Precision, scale::Scale},
		value_type::{
			ValueType,
			field::{FieldType, is_sumtype_tag, to_field},
		},
	},
};

use crate::{
	expression::{
		compare::{Equal, compare_columns},
		context::EvalContext,
	},
	stack::{Variable, field_label},
};

pub(crate) fn variable_scalar(ctx: &EvalContext, expr: &VariableExpression) -> Result<(Value, FieldType), ValueError> {
	let variable_name = expr.name();

	if variable_name == "env" {
		return Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into());
	}

	match ctx.symbols.get(variable_name) {
		Some(Variable::Scalar {
			value,
			field_type,
		}) => {
			let read = match value.clone() {
				Value::Any(inner)
					if matches!(
						inner.as_ref(),
						Value::List(items)
							if items.iter().all(|v| matches!(v, Value::Record(_)))
					) =>
				{
					Some(*inner)
				}
				Value::Enum(value) if is_param(ctx, variable_name) => Some(Value::Utf8(value.variant)),
				_ => None,
			};
			Ok(match read {
				Some(read) => {
					let field_type = FieldType::from(read.get_type());
					(read, field_type)
				}
				None => (value.clone(), field_type.clone()),
			})
		}
		Some(Variable::Rows {
			..
		})
		| Some(Variable::ForIterator {
			..
		})
		| Some(Variable::Closure(_)) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into()),
		None => {
			if let Some(value) = ctx.params.get_named(variable_name) {
				return Ok((value.clone(), FieldType::from(value.get_type())));
			}
			Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableNotFound {
					fragment: expr.fragment.clone(),
				},
				message: format!("Variable '{}' is not defined", variable_name),
			}
			.into())
		}
	}
}

fn column_label(column: &LayoutColumn) -> String {
	field_label(&to_field(&column.name, &column.field_type))
}

fn enum_field(
	ctx: &EvalContext,
	layout: &RowLayout,
	row: Option<&Row>,
	field_name: &str,
) -> Result<Option<Value>, ValueError> {
	let tag_name = format!("{field_name}_tag");
	let Some(column) = layout
		.columns()
		.iter()
		.find(|column| column.name == tag_name && is_sumtype_tag(&to_field(&column.name, &column.field_type)))
	else {
		return Ok(None);
	};
	let Some(id) = column.field_type.sumtype else {
		return Ok(None);
	};
	let tag = match row {
		Some(row) => row.value(column.slot),
		None => Value::none_of(ValueType::Uint8),
	};
	ctx.symbols.enum_variant(id, &tag, &column.name)
}

fn optional(field_type: &FieldType) -> FieldType {
	match &field_type.value_type {
		Some(ValueType::Option(_)) | None => field_type.clone(),
		Some(value_type) => FieldType {
			value_type: Some(ValueType::Option(Box::new(value_type.clone()))),
			..field_type.clone()
		},
	}
}

fn column_value_type(column: &LayoutColumn) -> ValueType {
	column.field_type
		.value_type
		.as_ref()
		.map(|value_type| value_type.inner_type().clone())
		.unwrap_or(ValueType::Any)
}

fn is_param(ctx: &EvalContext, name: &str) -> bool {
	ctx.params.get_named(name).is_some()
		|| name.parse::<usize>().is_ok_and(|index| index > 0 && ctx.params.get_ordinal(index - 1).is_some())
}

pub(crate) fn variable_field_scalar(
	ctx: &EvalContext,
	variable: &VariableExpression,
	field_name: &str,
) -> Result<(Value, FieldType), ValueError> {
	let variable_name = variable.name();
	match ctx.symbols.get(variable_name) {
		Some(Variable::Rows {
			layout,
			rows,
		}) => {
			let row = rows.first();
			match layout.user_columns().find(|column| column.name == field_name) {
				Some(column) => match row {
					Some(row) => Ok((row.value(column.slot), column.field_type.clone())),
					None => Ok((
						Value::none_of(column_value_type(column)),
						optional(&column.field_type),
					)),
				},
				None if let Some(value) = enum_field(ctx, layout, row, field_name)? => {
					let field_type = FieldType::from(value.get_type());
					Ok((value, field_type))
				}
				None => {
					let available: Vec<String> = layout.user_columns().map(column_label).collect();
					Err(TypeError::Runtime {
						kind: RuntimeErrorKind::FieldNotFound {
							variable: variable_name.to_string(),
							field: field_name.to_string(),
							available,
						},
						message: format!(
							"Field '{}' not found on variable '{}'",
							field_name, variable_name
						),
					}
					.into())
				}
			}
		}
		Some(Variable::Scalar {
			..
		})
		| Some(Variable::Closure(_)) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::FieldNotFound {
				variable: variable_name.to_string(),
				field: field_name.to_string(),
				available: vec![],
			},
			message: format!("Field '{}' not found on variable '{}'", field_name, variable_name),
		}
		.into()),
		Some(Variable::ForIterator {
			..
		}) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsDataframe {
				name: variable_name.to_string(),
			},
			message: format!(
				"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
				variable_name
			),
		}
		.into()),
		None => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableNotFound {
				fragment: variable.fragment.clone(),
			},
			message: format!("Variable '{}' is not defined", variable_name),
		}
		.into()),
	}
}

pub(crate) fn type_column(row_count: usize, ty: &ValueType, fragment: &Fragment) -> (FieldRef, ArrayRef) {
	let values: Vec<Value> = (0..row_count).map(|_| Value::Type(ty.clone())).collect();
	factory::any(fragment.text(), values)
}

pub(crate) fn combine_bool_columns(
	left: (FieldRef, ArrayRef),
	right: (FieldRef, ArrayRef),
	fragment: Fragment,
	combine_fn: fn(bool, bool) -> bool,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if left.1.len() != right.1.len() {
		return Err(length_mismatch(left.1.len(), right.1.len(), &fragment));
	}

	binary_op_unwrap_option(&left, &right, fragment.clone(), |left, right| {
		let (left, right) = (ColumnView::try_from(left)?, ColumnView::try_from(right)?);
		match (&left.data, &right.data) {
			(ViewData::Bool(l), ViewData::Bool(r)) => {
				let len = l.len();
				let mut data = Vec::with_capacity(len);
				let mut bitvec = Vec::with_capacity(len);

				for i in 0..len {
					data.push(combine_fn(l.value(i), r.value(i)));
					bitvec.push(true);
				}

				Ok(factory::bool_with_bitvec(fragment.text(), data, bitvec))
			}
			_ => {
				unreachable!("combine_bool_columns should only be called with boolean columns")
			}
		}
	})
}

fn list_items_contain(items: &[Value], element: &Value, fragment: &Fragment) -> bool {
	if items.iter().any(|item| item == element) {
		return true;
	}
	if items.is_empty() {
		return false;
	}

	if let Some(items_col) = build_homogeneous_buffer(items, fragment.text()) {
		let elems_col = factory::from_many(fragment.text(), element.clone(), items.len());
		return compare_columns::<Equal>(&items_col, &elems_col, fragment.clone(), |f, l, r| {
			TypeError::BinaryOperatorNotApplicable {
				operator: BinaryOp::Equal,
				left: l,
				right: r,
				fragment: f,
			}
			.into_diagnostic()
		})
		.and_then(|c| bool_column_has_true(&c))
		.unwrap_or(false);
	}

	list_items_contain_per_item(items, element, fragment)
}

fn list_items_contain_per_item(items: &[Value], element: &Value, fragment: &Fragment) -> bool {
	items.iter().any(|item| {
		let item_col = factory::from_one(fragment.text(), item.clone());
		let elem_col = factory::from_one(fragment.text(), element.clone());
		compare_columns::<Equal>(&item_col, &elem_col, fragment.clone(), |f, l, r| {
			TypeError::BinaryOperatorNotApplicable {
				operator: BinaryOp::Equal,
				left: l,
				right: r,
				fragment: f,
			}
			.into_diagnostic()
		})
		.and_then(|c| {
			let view = ColumnView::try_from(&c)?;
			Ok(match &view.data {
				ViewData::Bool(b) if view.logical_nulls().is_none() => b.value(0),
				_ => false,
			})
		})
		.unwrap_or(false)
	})
}

fn bool_column_has_true(col: &(FieldRef, ArrayRef)) -> Result<bool, ValueError> {
	let view = ColumnView::try_from(col)?;
	Ok(match &view.data {
		ViewData::Bool(b) => match view.logical_nulls() {
			Some(nulls) => (nulls.inner() & b.values()).has_true(),
			None => b.values().has_true(),
		},
		_ => false,
	})
}

fn build_homogeneous_buffer(items: &[Value], name: &str) -> Option<(FieldRef, ArrayRef)> {
	let first = items.first()?;
	let first_disc = discriminant(first);
	if !items.iter().all(|v| discriminant(v) == first_disc) {
		return None;
	}

	macro_rules! collect {
		($variant:ident, $constructor:ident $([$($arg:expr),*])?, |$x:ident| $convert:expr) => {{
			let data: Vec<_> = items
				.iter()
				.map(|v| match v {
					Value::$variant($x) => $convert,
					_ => unreachable!("homogeneous check guarantees variant"),
				})
				.collect();
			Some(factory::$constructor(name, $($($arg,)*)? data))
		}};
	}

	match first {
		Value::Bool(_) => collect!(Bool, bool, |x| *x),
		Value::Float32(_) => collect!(Float32, float32, |x| x.value()),
		Value::Float64(_) => collect!(Float64, float64, |x| x.value()),
		Value::Int8(_) => collect!(Int8, int8, |x| *x),
		Value::Int16(_) => collect!(Int16, int16, |x| *x),
		Value::Int32(_) => collect!(Int32, int32, |x| *x),
		Value::Int64(_) => collect!(Int64, int64, |x| *x),
		Value::Int128(_) => collect!(Int128, int128, |x| *x),
		Value::Uint8(_) => collect!(Uint8, uint8, |x| *x),
		Value::Uint16(_) => collect!(Uint16, uint16, |x| *x),
		Value::Uint32(_) => collect!(Uint32, uint32, |x| *x),
		Value::Uint64(_) => collect!(Uint64, uint64, |x| *x),
		Value::Uint128(_) => collect!(Uint128, uint128, |x| *x),
		Value::Utf8(_) => collect!(Utf8, utf8, |x| x.clone()),
		Value::Date(_) => collect!(Date, date, |x| *x),
		Value::DateTime(_) => collect!(DateTime, datetime, |x| *x),
		Value::Time(_) => collect!(Time, time, |x| *x),
		Value::Duration(_) => collect!(Duration, duration, |x| *x),
		Value::Uuid4(_) => collect!(Uuid4, uuid4, |x| *x),
		Value::Uuid7(_) => collect!(Uuid7, uuid7, |x| *x),
		Value::IdentityId(_) => collect!(IdentityId, identityid, |x| *x),
		Value::Blob(_) => collect!(Blob, blob, |x| x.clone()),
		Value::Decimal(_) => {
			let scale = items
				.iter()
				.filter_map(|v| match v {
					Value::Decimal(d) => Some(d.scale()),
					_ => None,
				})
				.max()?;
			if !items.iter().all(|v| matches!(v, Value::Decimal(d) if d.rescale(scale).is_some())) {
				return None;
			}
			collect!(Decimal, decimal[Precision::MAX, Scale::new(scale)], |x| x.clone())
		}
		Value::DictionaryId(_) => collect!(DictionaryId, dictionary_id, |x| *x),

		_ => None,
	}
}

pub(crate) fn list_contains_element(
	list_col: &(FieldRef, ArrayRef),
	element_col: &(FieldRef, ArrayRef),
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let (list_view, element_view) = (ColumnView::try_from(list_col)?, ColumnView::try_from(element_col)?);
	let len = list_col.1.len();
	let mut data = Vec::with_capacity(len);

	for i in 0..len {
		let list_value = list_view.get_value(i);
		let element_value = element_view.get_value(i);

		let contained = match &list_value {
			Value::List(items) => list_items_contain(items, &element_value, fragment),
			Value::Tuple(items) => list_items_contain(items, &element_value, fragment),
			Value::Any(boxed) => match boxed.as_ref() {
				Value::List(items) => list_items_contain(items, &element_value, fragment),
				Value::Tuple(items) => list_items_contain(items, &element_value, fragment),
				_ => false,
			},
			_ => false,
		};
		data.push(contained);
	}

	Ok(factory::bool(fragment.text(), data))
}

pub(crate) fn is_truthy(value: &Value) -> bool {
	match value {
		Value::Bool(true) => true,
		Value::Bool(false) => false,
		Value::None {
			..
		} => false,
		Value::Int8(0) | Value::Int16(0) | Value::Int32(0) | Value::Int64(0) | Value::Int128(0) => false,
		Value::Uint8(0) | Value::Uint16(0) | Value::Uint32(0) | Value::Uint64(0) | Value::Uint128(0) => false,
		Value::Int8(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::Int128(_) => true,
		Value::Uint8(_) | Value::Uint16(_) | Value::Uint32(_) | Value::Uint64(_) | Value::Uint128(_) => true,
		Value::Utf8(s) => !s.is_empty(),
		_ => true,
	}
}

pub(crate) fn enforce_cast_constraint(
	column: &(FieldRef, ArrayRef),
	target: &ValueType,
	constraint: &Option<Constraint>,
	fragment: &Fragment,
) -> Result<(), ValueError> {
	let Some(constraint) = constraint else {
		return Ok(());
	};
	let checked = TypeConstraint::with_constraint(target.clone(), constraint.clone());
	let view = ColumnView::try_from(column)?;
	for row in (0..view.len()).filter(|&row| !view.none_at(row)) {
		if let Err(mut error) = checked.coerce(&mut view.get_value(row)) {
			error.0.fragment = fragment.clone();
			return Err(error);
		}
	}
	Ok(())
}

pub(crate) fn wrap_cast_error(err: ValueError, fragment: Fragment, target: &ValueType) -> ValueError {
	if err.0.code.starts_with("CAST_") {
		return err;
	}
	let cause = err.diagnostic();
	let wrapped = if target.is_bool() {
		CastError::InvalidBoolean {
			fragment,
			cause,
		}
	} else if target.is_temporal() {
		CastError::InvalidTemporal {
			fragment,
			target: target.clone(),
			cause,
		}
	} else if target.is_uuid() || *target == ValueType::IdentityId {
		CastError::InvalidUuid {
			fragment,
			target: target.clone(),
			cause,
		}
	} else {
		CastError::InvalidNumber {
			fragment,
			target: target.clone(),
			cause,
		}
	};
	ValueError::from(wrapped)
}

#[cfg(test)]
mod tests;
