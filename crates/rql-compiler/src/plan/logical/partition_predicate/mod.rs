// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod range;

use reifydb_model::{
	interface::catalog::{
		column::Column,
		partition::{PartitionColumn, PartitionMode},
	},
	partition::layout::PartitionLayout,
};
use reifydb_rql_expression::{
	Expression,
	constant::ConstantExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::PartitionKey;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		boolean::parse::parse_bool,
		number::parse::{parse_primitive_int, parse_primitive_uint},
		partition::Partition,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
		uuid::parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		value_type::ValueType,
	},
};

pub fn extract_partition(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Option<Partition> {
	if partition_by.is_empty() {
		return None;
	}

	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);

	let mut values: Vec<Value> = Vec::with_capacity(partition_by.len());
	for declared in partition_by {
		let col = columns.iter().find(|c| c.name == declared.name)?;
		if keyed_by_id(col, declared) {
			return None;
		}
		let value_type = constant_type(col, declared);
		let fragment = conjuncts.iter().find_map(|e| eq_literal_for(e, &declared.name, &value_type))?;
		values.push(partition_value(&value_type, fragment)?);
	}

	PartitionLayout::of(columns, partition_by).partition_of_constants(&values).ok()
}

pub fn extract_partition_keys(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Option<Vec<PartitionKey>> {
	if partition_by.is_empty() {
		return None;
	}

	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);

	if let [declared] = partition_by {
		let col = columns.iter().find(|c| c.name == declared.name)?;
		let value_type = constant_type(col, declared);
		let equality = conjuncts.iter().any(|e| eq_key_for(e, &declared.name, &value_type).is_some());
		if !equality
			&& let Some(key) = conjuncts.iter().find_map(|e| in_key_for(e, &declared.name, &value_type))
		{
			return Some(vec![through_dictionary(col, declared, key)]);
		}
	}

	let mut keys = Vec::with_capacity(partition_by.len());
	for declared in partition_by {
		let col = columns.iter().find(|c| c.name == declared.name)?;
		let value_type = constant_type(col, declared);
		keys.push(through_dictionary(
			col,
			declared,
			conjuncts.iter().find_map(|e| eq_key_for(e, &declared.name, &value_type))?,
		));
	}

	keys.iter()
		.any(|key| matches!(key, PartitionKey::Variable { .. } | PartitionKey::Dictionary { .. }))
		.then_some(keys)
}

fn keyed_by_id(col: &Column, declared: &PartitionColumn) -> bool {
	col.dictionary_id.is_some() && declared.mode == PartitionMode::Stored
}

fn constant_type(col: &Column, declared: &PartitionColumn) -> ValueType {
	match (declared.mode, col.constraint.get_type()) {
		(PartitionMode::Value, ValueType::DictionaryId(decoded)) => decoded.spec().value_type.clone(),
		(_, stored) => stored,
	}
}

fn through_dictionary(col: &Column, declared: &PartitionColumn, key: PartitionKey) -> PartitionKey {
	match col.dictionary_id {
		Some(dictionary) if keyed_by_id(col, declared) => PartitionKey::Dictionary {
			dictionary,
			key: Box::new(key),
		},
		_ => key,
	}
}

fn eq_key_for(expr: &Expression, col_name: &str, value_type: &ValueType) -> Option<PartitionKey> {
	let Expression::Equal(eq) = expr else {
		return None;
	};
	let other = if is_column(&eq.left, col_name) {
		&eq.right
	} else if is_column(&eq.right, col_name) {
		&eq.left
	} else {
		return None;
	};
	let variable = match other.as_ref() {
		Expression::Variable(variable) => variable.clone(),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => VariableExpression {
			fragment: fragment.clone(),
		},
		_ => {
			let fragment = literal_fragment(other, value_type)?;
			return partition_value(value_type, fragment).map(PartitionKey::Constant);
		}
	};
	Some(PartitionKey::Variable {
		variable,
		ty: value_type.clone(),
	})
}

fn in_key_for(expr: &Expression, col_name: &str, value_type: &ValueType) -> Option<PartitionKey> {
	let Expression::In(in_expr) = expr else {
		return None;
	};
	if in_expr.negated || !is_column(&in_expr.value, col_name) {
		return None;
	}
	match in_expr.list.as_ref() {
		Expression::List(list) => item_keys(list.expressions.items(), value_type),
		Expression::Tuple(tuple) => item_keys(&tuple.expressions, value_type),
		other => variable_of(other).map(|variable| PartitionKey::InList {
			variable,
			ty: value_type.clone(),
		}),
	}
}

fn item_keys(items: &[Expression], value_type: &ValueType) -> Option<PartitionKey> {
	items.iter()
		.map(|item| match variable_of(item) {
			Some(variable) => Some(PartitionKey::Variable {
				variable,
				ty: value_type.clone(),
			}),
			None => partition_value(value_type, literal_fragment(item, value_type)?)
				.map(PartitionKey::Constant),
		})
		.collect::<Option<Vec<_>>>()
		.map(PartitionKey::In)
}

fn variable_of(expr: &Expression) -> Option<VariableExpression> {
	match expr {
		Expression::Variable(variable) => Some(variable.clone()),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => Some(VariableExpression {
			fragment: fragment.clone(),
		}),
		_ => None,
	}
}

fn flatten_and<'a>(expr: &'a Expression, out: &mut Vec<&'a Expression>) {
	match expr {
		Expression::And(and) => {
			flatten_and(&and.left, out);
			flatten_and(&and.right, out);
		}
		other => out.push(other),
	}
}

fn eq_literal_for(expr: &Expression, col_name: &str, value_type: &ValueType) -> Option<Fragment> {
	let Expression::Equal(eq) = expr else {
		return None;
	};
	if is_column(&eq.left, col_name) {
		return literal_fragment(&eq.right, value_type);
	}
	if is_column(&eq.right, col_name) {
		return literal_fragment(&eq.left, value_type);
	}
	None
}

fn is_column(expr: &Expression, col_name: &str) -> bool {
	match expr {
		Expression::Column(ColumnExpression(col)) => col.name.text() == col_name,
		Expression::AccessSource(access) => access.column.name.text() == col_name,
		_ => false,
	}
}

fn literal_fragment(expr: &Expression, value_type: &ValueType) -> Option<Fragment> {
	match expr {
		Expression::Constant(constant) => constant_fragment(constant, value_type),
		Expression::Cast(cast) => {
			if cast.to.ty != *value_type {
				return None;
			}
			match cast.expression.as_ref() {
				Expression::Constant(ConstantExpression::Text {
					fragment,
				}) => Some(fragment.clone()),
				_ => None,
			}
		}
		_ => None,
	}
}

fn constant_fragment(constant: &ConstantExpression, value_type: &ValueType) -> Option<Fragment> {
	match constant {
		ConstantExpression::Text {
			fragment,
		} if *value_type == ValueType::Utf8 => Some(fragment.clone()),
		ConstantExpression::Bool {
			fragment,
		} if *value_type == ValueType::Bool => Some(fragment.clone()),
		ConstantExpression::Number {
			fragment,
		} if value_type.is_number() => Some(fragment.clone()),
		_ => None,
	}
}

fn partition_value(value_type: &ValueType, fragment: Fragment) -> Option<Value> {
	match value_type {
		ValueType::Bool => parse_bool(fragment).ok().map(Value::Bool),
		ValueType::Int8 => parse_primitive_int::<i8>(fragment).ok().map(Value::Int8),
		ValueType::Int16 => parse_primitive_int::<i16>(fragment).ok().map(Value::Int16),
		ValueType::Int32 => parse_primitive_int::<i32>(fragment).ok().map(Value::Int32),
		ValueType::Int64 => parse_primitive_int::<i64>(fragment).ok().map(Value::Int64),
		ValueType::Int128 => parse_primitive_int::<i128>(fragment).ok().map(Value::Int128),
		ValueType::Uint8 => parse_primitive_uint::<u8>(fragment).ok().map(Value::Uint8),
		ValueType::Uint16 => parse_primitive_uint::<u16>(fragment).ok().map(Value::Uint16),
		ValueType::Uint32 => parse_primitive_uint::<u32>(fragment).ok().map(Value::Uint32),
		ValueType::Uint64 => parse_primitive_uint::<u64>(fragment).ok().map(Value::Uint64),
		ValueType::Uint128 => parse_primitive_uint::<u128>(fragment).ok().map(Value::Uint128),
		ValueType::Utf8 => Some(Value::Utf8(fragment.text().to_string())),
		ValueType::Date => parse_date(fragment).ok().map(Value::Date),
		ValueType::DateTime => parse_datetime(fragment).ok().map(Value::DateTime),
		ValueType::Time => parse_time(fragment).ok().map(Value::Time),
		ValueType::Duration => parse_duration(fragment).ok().map(Value::Duration),
		ValueType::Uuid4 => parse_uuid4(fragment).ok().map(Value::Uuid4),
		ValueType::Uuid7 => parse_uuid7(fragment).ok().map(Value::Uuid7),
		ValueType::IdentityId => parse_identity_id(fragment).ok().map(Value::IdentityId),
		_ => None,
	}
}

#[cfg(test)]
mod tests;
