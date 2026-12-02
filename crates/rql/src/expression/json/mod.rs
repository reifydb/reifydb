// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod decode;
pub(crate) mod encode;
pub(crate) mod types;

use reifydb_core::expression::Expression;
use reifydb_value::error::{TypeError, ValueError};
use serde::{Deserialize, Serialize};
use serde_json::{from_str, to_string, to_string_pretty};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JsonExpression {
	None,
	Bool {
		value: String,
	},
	Number {
		value: String,
	},
	Text {
		value: String,
	},
	Temporal {
		value: String,
	},
	Duration {
		value: String,
	},

	Column {
		namespace: String,
		object: String,
		name: String,
	},
	AccessSource {
		namespace: String,
		object: String,
		name: String,
	},
	Variable {
		name: String,
	},
	#[serde(rename = "parameter_ordinal")]
	ParameterOrdinal {
		ordinal: String,
	},
	#[serde(rename = "parameter_named")]
	ParameterNamed {
		name: String,
	},

	GreaterThan {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	GreaterThanEqual {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	LessThan {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	LessThanEqual {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Equal {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	NotEqual {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},

	And {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Or {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Xor {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},

	Add {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Sub {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Mul {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Div {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},
	Rem {
		left: Box<JsonExpression>,
		right: Box<JsonExpression>,
	},

	Alias {
		alias: String,
		expression: Box<JsonExpression>,
	},
	Cast {
		expression: Box<JsonExpression>,
		to: String,
	},
	Call {
		function: String,
		args: Vec<JsonExpression>,
	},
	Tuple {
		expressions: Vec<JsonExpression>,
	},
	List {
		expressions: Vec<JsonExpression>,
	},
	Record {
		fields: Vec<(String, JsonExpression)>,
	},
	Prefix {
		operator: String,
		expression: Box<JsonExpression>,
	},
	Between {
		value: Box<JsonExpression>,
		lower: Box<JsonExpression>,
		upper: Box<JsonExpression>,
	},
	In {
		value: Box<JsonExpression>,
		list: Box<JsonExpression>,
		negated: bool,
	},
	Contains {
		value: Box<JsonExpression>,
		list: Box<JsonExpression>,
	},
	If {
		condition: Box<JsonExpression>,
		then: Box<JsonExpression>,
		else_ifs: Vec<JsonElseIf>,
		#[serde(skip_serializing_if = "Option::is_none")]
		else_expr: Option<Box<JsonExpression>>,
	},
	Map {
		expressions: Vec<JsonExpression>,
	},
	Extend {
		expressions: Vec<JsonExpression>,
	},
	Type {
		ty: String,
	},
	FieldAccess {
		object: Box<JsonExpression>,
		field: String,
	},
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JsonElseIf {
	pub condition: Box<JsonExpression>,
	pub then: Box<JsonExpression>,
}

pub fn to_json(expr: &Expression) -> String {
	let json_expr: JsonExpression = expr.into();
	to_string(&json_expr).expect("JsonExpression should always serialize")
}

pub fn to_json_pretty(expr: &Expression) -> String {
	let json_expr: JsonExpression = expr.into();
	to_string_pretty(&json_expr).expect("JsonExpression should always serialize")
}

pub fn from_json(json: &str) -> Result<Expression, ValueError> {
	let json_expr: JsonExpression = from_str(json).map_err(|e| {
		ValueError::from(TypeError::SerdeDeserialize {
			message: e.to_string(),
		})
	})?;
	json_expr.try_into()
}

#[cfg(test)]
pub mod tests;
