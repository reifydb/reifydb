// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		AccessObjectExpression, AddExpression, AliasExpression, AndExpression, BetweenExpression,
		CallExpression, CastExpression, ColumnExpression, ConstantExpression, ContainsExpression,
		DivExpression, ElseIfExpression, EqExpression, Expression, ExtendExpression, FieldAccessExpression,
		GreaterThanEqExpression, GreaterThanExpression, IdentExpression, IfExpression, InExpression,
		LessThanEqExpression, LessThanExpression, ListExpression, MapExpression, MulExpression,
		NotEqExpression, OrExpression, ParameterExpression, PrefixExpression, PrefixOperator, RecordExpression,
		RemExpression, SubExpression, TupleExpression, TypeExpression, VariableExpression, XorExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
	internal,
};
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		constraint::{Constraint, bytes::MaxBytes, precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};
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

fn extract_object(cp: &ColumnObject) -> (String, String) {
	match cp {
		ColumnObject::Qualified {
			namespace,
			name,
		} => (namespace.text().to_string(), name.text().to_string()),
		ColumnObject::Alias(alias) => ("_alias".to_string(), alias.text().to_string()),
	}
}

fn joined_call_fragment(func: &IdentExpression, args: &[Expression]) -> Fragment {
	let args = args.iter().map(|arg| arg.full_fragment_owned().text().to_string()).collect::<Vec<_>>().join(",");
	Fragment::Internal {
		text: Arc::from(format!("{}({})", func.0.text(), args)),
	}
}

fn internal_fragment(text: &str) -> Fragment {
	Fragment::Internal {
		text: Arc::from(text),
	}
}

impl From<&Expression> for JsonExpression {
	fn from(expr: &Expression) -> Self {
		match expr {
			Expression::Constant(constant) => match constant {
				ConstantExpression::None {
					..
				} => JsonExpression::None,
				ConstantExpression::Bool {
					fragment,
				} => JsonExpression::Bool {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Number {
					fragment,
				} => JsonExpression::Number {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Text {
					fragment,
				} => JsonExpression::Text {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Temporal {
					fragment,
				} => JsonExpression::Temporal {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Duration {
					fragment,
				} => JsonExpression::Duration {
					value: fragment.text().to_string(),
				},
			},

			Expression::Column(ColumnExpression(col)) => {
				let (namespace, object) = extract_object(&col.object);
				JsonExpression::Column {
					namespace,
					object,
					name: col.name.text().to_string(),
				}
			}
			Expression::AccessSource(AccessObjectExpression {
				column,
			}) => {
				let (namespace, object) = extract_object(&column.object);
				JsonExpression::AccessSource {
					namespace,
					object,
					name: column.name.text().to_string(),
				}
			}
			Expression::Variable(var) => JsonExpression::Variable {
				name: var.name().to_string(),
			},
			Expression::Parameter(param) => match param {
				ParameterExpression::Ordinal {
					fragment,
				} => JsonExpression::ParameterOrdinal {
					ordinal: fragment.text()[1..].to_string(),
				},
				ParameterExpression::Named {
					fragment,
				} => JsonExpression::ParameterNamed {
					name: fragment.text()[1..].to_string(),
				},
			},

			Expression::GreaterThan(e) => JsonExpression::GreaterThan {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::GreaterThanEqual(e) => JsonExpression::GreaterThanEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::LessThan(e) => JsonExpression::LessThan {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::LessThanEqual(e) => JsonExpression::LessThanEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Equal(e) => JsonExpression::Equal {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::NotEqual(e) => JsonExpression::NotEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::And(e) => JsonExpression::And {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Or(e) => JsonExpression::Or {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Xor(e) => JsonExpression::Xor {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::Add(e) => JsonExpression::Add {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Sub(e) => JsonExpression::Sub {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Mul(e) => JsonExpression::Mul {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Div(e) => JsonExpression::Div {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Rem(e) => JsonExpression::Rem {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::Alias(e) => JsonExpression::Alias {
				alias: e.alias.name().to_string(),
				expression: Box::new((&*e.expression).into()),
			},
			Expression::Cast(e) => JsonExpression::Cast {
				expression: Box::new((&*e.expression).into()),
				to: cast_type_name(&e.to),
			},
			Expression::Call(e) => JsonExpression::Call {
				function: e.func.name().to_string(),
				args: e.args.iter().map(|a| a.into()).collect(),
			},
			Expression::Tuple(e) => JsonExpression::Tuple {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::List(e) => JsonExpression::List {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Record(e) => JsonExpression::Record {
				fields: e.fields.iter().map(|(name, a)| (name.text().to_string(), a.into())).collect(),
			},
			Expression::Prefix(e) => {
				let operator = match &e.operator {
					PrefixOperator::Minus(_) => "-",
					PrefixOperator::Plus(_) => "+",
					PrefixOperator::Not(_) => "not",
				};
				JsonExpression::Prefix {
					operator: operator.to_string(),
					expression: Box::new((&*e.expression).into()),
				}
			}
			Expression::Between(e) => JsonExpression::Between {
				value: Box::new((&*e.value).into()),
				lower: Box::new((&*e.lower).into()),
				upper: Box::new((&*e.upper).into()),
			},
			Expression::In(e) => JsonExpression::In {
				value: Box::new((&*e.value).into()),
				list: Box::new((&*e.list).into()),
				negated: e.negated,
			},
			Expression::Contains(e) => JsonExpression::Contains {
				value: Box::new((&*e.value).into()),
				list: Box::new((&*e.list).into()),
			},
			Expression::If(e) => JsonExpression::If {
				condition: Box::new((&*e.condition).into()),
				then: Box::new((&*e.then_expr).into()),
				else_ifs: e
					.else_ifs
					.iter()
					.map(|ei| JsonElseIf {
						condition: Box::new((&*ei.condition).into()),
						then: Box::new((&*ei.then_expr).into()),
					})
					.collect(),
				else_expr: e.else_expr.as_ref().map(|ee| Box::new((&**ee).into())),
			},
			Expression::Map(e) => JsonExpression::Map {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Extend(e) => JsonExpression::Extend {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Type(e) => JsonExpression::Type {
				ty: type_name(&e.ty),
			},
			Expression::IsVariant(_) => JsonExpression::Type {
				ty: "IsVariant".to_string(),
			},
			Expression::FieldAccess(e) => JsonExpression::FieldAccess {
				object: Box::new((&*e.object).into()),
				field: e.field.text().to_string(),
			},
		}
	}
}

impl TryFrom<JsonExpression> for Expression {
	type Error = ValueError;

	fn try_from(json: JsonExpression) -> Result<Self, ValueError> {
		Ok(match json {
			JsonExpression::None => Expression::Constant(ConstantExpression::None {
				fragment: Fragment::None,
			}),
			JsonExpression::Bool {
				value,
			} => Expression::Constant(ConstantExpression::Bool {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Number {
				value,
			} => Expression::Constant(ConstantExpression::Number {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Text {
				value,
			} => Expression::Constant(ConstantExpression::Text {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Temporal {
				value,
			} => Expression::Constant(ConstantExpression::Temporal {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Duration {
				value,
			} => Expression::Constant(ConstantExpression::Duration {
				fragment: internal_fragment(&value),
			}),

			JsonExpression::Column {
				namespace,
				object,
				name,
			} => Expression::Column(ColumnExpression(ColumnIdentifier {
				object: ColumnObject::Qualified {
					namespace: internal_fragment(&namespace),
					name: internal_fragment(&object),
				},
				name: internal_fragment(&name),
			})),
			JsonExpression::AccessSource {
				namespace,
				object,
				name,
			} => Expression::AccessSource(AccessObjectExpression {
				column: ColumnIdentifier {
					object: ColumnObject::Qualified {
						namespace: internal_fragment(&namespace),
						name: internal_fragment(&object),
					},
					name: internal_fragment(&name),
				},
			}),
			JsonExpression::Variable {
				name,
			} => Expression::Variable(VariableExpression {
				fragment: internal_fragment(&format!("${}", name)),
			}),
			JsonExpression::ParameterOrdinal {
				ordinal,
			} => Expression::Parameter(ParameterExpression::Ordinal {
				fragment: internal_fragment(&format!("${}", ordinal)),
			}),
			JsonExpression::ParameterNamed {
				name,
			} => Expression::Parameter(ParameterExpression::Named {
				fragment: internal_fragment(&format!("${}", name)),
			}),

			JsonExpression::GreaterThan {
				left,
				right,
			} => Expression::GreaterThan(GreaterThanExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::GreaterThanEqual {
				left,
				right,
			} => Expression::GreaterThanEqual(GreaterThanEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::LessThan {
				left,
				right,
			} => Expression::LessThan(LessThanExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::LessThanEqual {
				left,
				right,
			} => Expression::LessThanEqual(LessThanEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Equal {
				left,
				right,
			} => Expression::Equal(EqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::NotEqual {
				left,
				right,
			} => Expression::NotEqual(NotEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::And {
				left,
				right,
			} => Expression::And(AndExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Or {
				left,
				right,
			} => Expression::Or(OrExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Xor {
				left,
				right,
			} => Expression::Xor(XorExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::Add {
				left,
				right,
			} => Expression::Add(AddExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Sub {
				left,
				right,
			} => Expression::Sub(SubExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Mul {
				left,
				right,
			} => Expression::Mul(MulExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Div {
				left,
				right,
			} => Expression::Div(DivExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Rem {
				left,
				right,
			} => Expression::Rem(RemExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::Alias {
				alias,
				expression,
			} => Expression::Alias(AliasExpression {
				alias: IdentExpression(internal_fragment(&alias)),
				expression: Box::new((*expression).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Cast {
				expression,
				to,
			} => {
				let (ty, constraint) = parse_cast_type(&to)?;
				Expression::Cast(CastExpression {
					expression: Box::new((*expression).try_into()?),
					to: TypeExpression {
						ty,
						fragment: internal_fragment(&to),
						constraint,
					},
					fragment: Fragment::None,
				})
			}
			JsonExpression::Call {
				function,
				args,
			} => {
				let func = IdentExpression(internal_fragment(&function));
				let args = args
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?;
				let full_fragment = joined_call_fragment(&func, &args);
				Expression::Call(CallExpression {
					func,
					args,
					fragment: Fragment::None,
					full_fragment,
				})
			}
			JsonExpression::Tuple {
				expressions,
			} => Expression::Tuple(TupleExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::List {
				expressions,
			} => Expression::List(ListExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Record {
				fields,
			} => Expression::Record(RecordExpression {
				fields: fields
					.into_iter()
					.map(|(name, a)| Ok((internal_fragment(&name), a.try_into()?)))
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Prefix {
				operator,
				expression,
			} => {
				let op = match operator.as_str() {
					"-" => PrefixOperator::Minus(Fragment::None),
					"+" => PrefixOperator::Plus(Fragment::None),
					"not" => PrefixOperator::Not(Fragment::None),
					_ => {
						return Err(ValueError(Box::new(internal!(
							"Unknown prefix operator: {}",
							operator
						))));
					}
				};
				Expression::Prefix(PrefixExpression {
					operator: op,
					expression: Box::new((*expression).try_into()?),
					fragment: Fragment::None,
				})
			}
			JsonExpression::Between {
				value,
				lower,
				upper,
			} => Expression::Between(BetweenExpression {
				value: Box::new((*value).try_into()?),
				lower: Box::new((*lower).try_into()?),
				upper: Box::new((*upper).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::In {
				value,
				list,
				negated,
			} => Expression::In(InExpression {
				value: Box::new((*value).try_into()?),
				list: Box::new((*list).try_into()?),
				negated,
				fragment: Fragment::None,
			}),
			JsonExpression::Contains {
				value,
				list,
			} => Expression::Contains(ContainsExpression {
				value: Box::new((*value).try_into()?),
				list: Box::new((*list).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::If {
				condition,
				then,
				else_ifs,
				else_expr,
			} => {
				let converted_else: Option<Box<Expression>> = match else_expr {
					Some(ee) => Some(Box::new((*ee).try_into()?)),
					None => None,
				};
				Expression::If(IfExpression {
					condition: Box::new((*condition).try_into()?),
					then_expr: Box::new((*then).try_into()?),
					else_ifs: else_ifs
						.into_iter()
						.map(|ei| {
							Ok(ElseIfExpression {
								condition: Box::new((*ei.condition).try_into()?),
								then_expr: Box::new((*ei.then).try_into()?),
								fragment: Fragment::None,
							})
						})
						.collect::<Result<Vec<_>, ValueError>>()?,
					else_expr: converted_else,
					fragment: Fragment::None,
				})
			}
			JsonExpression::Map {
				expressions,
			} => Expression::Map(MapExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Extend {
				expressions,
			} => Expression::Extend(ExtendExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Type {
				ty,
			} => {
				let parsed_ty = parse_type(&ty)?;
				Expression::Type(TypeExpression {
					ty: parsed_ty,
					fragment: internal_fragment(&ty),
					constraint: None,
				})
			}
			JsonExpression::FieldAccess {
				object,
				field,
			} => Expression::FieldAccess(FieldAccessExpression {
				object: Box::new((*object).try_into()?),
				field: internal_fragment(&field),
				fragment: Fragment::None,
			}),
		})
	}
}

fn type_name(ty: &ValueType) -> String {
	match ty.precision() {
		Some(_) => ty.to_string(),
		None => format!("{:?}", ty),
	}
}

fn cast_type_name(to: &TypeExpression) -> String {
	match &to.constraint {
		Some(Constraint::MaxBytes(max)) => format!("{}({})", type_name(&to.ty), usize::from(*max)),
		_ => type_name(&to.ty),
	}
}

fn parse_cast_type(s: &str) -> Result<(ValueType, Option<Constraint>), ValueError> {
	let lower = s.to_lowercase();
	let sized = lower.strip_suffix(')').and_then(|rest| rest.split_once('('));
	if let Some((name @ ("utf8" | "blob"), bytes)) = sized {
		let max = bytes
			.trim()
			.parse::<u32>()
			.map_err(|_| ValueError(Box::new(internal!("Invalid type parameter: {}", s))))?;
		let ty = if name == "utf8" {
			ValueType::Utf8
		} else {
			ValueType::Blob
		};
		return Ok((ty, Some(Constraint::MaxBytes(MaxBytes::new(max)))));
	}
	Ok((parse_type(s)?, None))
}

fn parse_family_type(s: &str) -> Result<Option<ValueType>, ValueError> {
	let Some((name, params)) = s.strip_suffix(')').and_then(|rest| rest.split_once('(')) else {
		return Ok(None);
	};
	let param = |text: &str| -> Result<u8, ValueError> {
		text.trim().parse::<u8>().map_err(|_| ValueError(Box::new(internal!("Invalid type parameter: {}", s))))
	};
	Ok(match (name, params.split_once(',')) {
		("decimal", Some((p, sc))) => {
			let precision = Precision::try_new(param(p)?)?;
			Some(ValueType::decimal(precision, Scale::try_new_with_precision(param(sc)?, precision)?))
		}
		_ => None,
	})
}

fn parse_type(s: &str) -> Result<ValueType, ValueError> {
	if let Some(ty) = parse_family_type(&s.to_lowercase())? {
		return Ok(ty);
	}
	let ty = match s.to_lowercase().as_str() {
		"boolean" => ValueType::Boolean,
		"bool" => ValueType::Boolean,
		"int1" => ValueType::Int1,
		"int2" => ValueType::Int2,
		"int4" => ValueType::Int4,
		"int8" => ValueType::Int8,
		"int16" => ValueType::Int16,
		"int32" => ValueType::Int4,
		"int64" => ValueType::Int8,
		"uint1" => ValueType::Uint1,
		"uint2" => ValueType::Uint2,
		"uint4" => ValueType::Uint4,
		"uint8" => ValueType::Uint8,
		"uint16" => ValueType::Uint16,
		"float4" => ValueType::Float4,
		"float8" => ValueType::Float8,
		"float32" => ValueType::Float4,
		"float64" => ValueType::Float8,
		"utf8" => ValueType::Utf8,
		"string" => ValueType::Utf8,
		"text" => ValueType::Utf8,
		"blob" => ValueType::Blob,
		"uuid4" => ValueType::Uuid4,
		"uuid7" => ValueType::Uuid7,
		"date" => ValueType::Date,
		"time" => ValueType::Time,
		"datetime" => ValueType::DateTime,
		"duration" => ValueType::Duration,
		"identityid" => ValueType::IdentityId,
		"decimal" => ValueType::DECIMAL,
		_ => {
			return Err(ValueError(Box::new(internal!("Unknown type: {}", s))));
		}
	};

	Ok(ty)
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
