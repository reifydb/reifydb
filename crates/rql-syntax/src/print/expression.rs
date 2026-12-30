// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	compound::PrefixOperator,
	constant::{ConstantExpression, TypeExpression},
	identifier::ColumnObject,
	reference::ParameterExpression,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::Constraint,
		system_columns::SystemColumn,
		value_type::{ValueType, scalar::ScalarType},
	},
};

use crate::{
	ast::{
		ast::{
			Ast, AstCallFunction, AstCast, AstInline, AstInlineKeyedValue, AstStatement,
			column::{AstType, AstTypeParameter},
			control::{AstBlock, AstElseIf, AstIf},
			expression::{
				AstBetween, AstInfix, AstLiteralBoolean, AstLiteralDuration, AstLiteralNone,
				AstLiteralNumber, AstLiteralTemporal, AstLiteralText, AstPrefix, AstPrefixOperator,
				AstSystemColumn, AstTuple, AstVariable, InfixOperator,
			},
			query::{AstExtend, AstList, AstLiteral, AstMap},
		},
		identifier::{MaybeQualifiedFunctionIdentifier, UnqualifiedIdentifier},
	},
	print::{error::PrintError, printer::print_label},
};

pub fn display_label(expr: &Expression) -> Fragment {
	match expr {
		Expression::Alias(alias) => alias.alias.0.clone(),
		Expression::Column(column) => column.0.label(),
		_ => {
			let label = to_label_syntax(expr)
				.and_then(|tree| print_label(&tree))
				.unwrap_or_else(|error| panic!("no label for {expr:?}: {error:?}"));
			Fragment::internal(label)
		}
	}
}

pub fn to_syntax(expr: &Expression) -> Result<Ast, PrintError> {
	build(expr, false)
}

fn to_label_syntax(expr: &Expression) -> Result<Ast, PrintError> {
	build(expr, true)
}

fn build(expr: &Expression, label: bool) -> Result<Ast, PrintError> {
	Ok(match expr {
		Expression::AccessSource(access) => {
			let object = match &access.column.object {
				ColumnObject::Qualified {
					name,
					..
				} => name,
				ColumnObject::Alias(alias) => alias,
			};
			infix(InfixOperator::AccessTable(op(".")), ident(object), ident(&access.column.name))
		}
		Expression::Alias(alias) => {
			infix(InfixOperator::As(op(":")), build(&alias.expression, label)?, ident(&alias.alias.0))
		}
		Expression::Cast(cast) => Ast::Cast(AstCast {
			token: op("cast"),
			paren: op("("),
			expression: Box::new(build(&cast.expression, label)?),
			ty: cast_type(&cast.to, label)?,
		}),
		Expression::Constant(constant) => Ast::Literal(literal(constant, None)),
		Expression::LiftedLiteral(lifted) => Ast::Literal(literal(&lifted.constant, Some(lifted.index))),
		Expression::Column(column) if label => ident(&column.0.label()),
		Expression::Column(column) => match SystemColumn::from_name(column.0.name.text()) {
			Some(_) => Ast::SystemColumn(AstSystemColumn {
				token: column.0.name.clone(),
			}),
			None => ident(&column.0.name),
		},
		Expression::Add(e) => binary(InfixOperator::Add(op("+")), &e.left, &e.right, label)?,
		Expression::Sub(e) => binary(InfixOperator::Subtract(op("-")), &e.left, &e.right, label)?,
		Expression::Mul(e) => binary(InfixOperator::Multiply(op("*")), &e.left, &e.right, label)?,
		Expression::Div(e) => binary(InfixOperator::Divide(op("/")), &e.left, &e.right, label)?,
		Expression::Rem(e) => binary(InfixOperator::Rem(op("%")), &e.left, &e.right, label)?,
		Expression::GreaterThan(e) => binary(InfixOperator::GreaterThan(op(">")), &e.left, &e.right, label)?,
		Expression::GreaterThanEqual(e) => {
			binary(InfixOperator::GreaterThanEqual(op(">=")), &e.left, &e.right, label)?
		}
		Expression::LessThan(e) => binary(InfixOperator::LessThan(op("<")), &e.left, &e.right, label)?,
		Expression::LessThanEqual(e) => {
			binary(InfixOperator::LessThanEqual(op("<=")), &e.left, &e.right, label)?
		}
		Expression::Equal(e) => binary(InfixOperator::Equal(op("==")), &e.left, &e.right, label)?,
		Expression::NotEqual(e) => binary(InfixOperator::NotEqual(op("!=")), &e.left, &e.right, label)?,
		Expression::And(e) => binary(InfixOperator::And(op("and")), &e.left, &e.right, label)?,
		Expression::Or(e) => binary(InfixOperator::Or(op("or")), &e.left, &e.right, label)?,
		Expression::Xor(e) => binary(InfixOperator::Xor(op("xor")), &e.left, &e.right, label)?,
		Expression::In(e) => {
			let operator = if e.negated {
				InfixOperator::NotIn(op("not in"))
			} else {
				InfixOperator::In(op("in"))
			};
			binary(operator, &e.value, &e.list, label)?
		}
		Expression::Contains(e) => binary(InfixOperator::Contains(op("contains")), &e.value, &e.list, label)?,
		Expression::Between(e) => Ast::Between(AstBetween {
			token: op("between"),
			value: Box::new(build(&e.value, label)?),
			lower: Box::new(build(&e.lower, label)?),
			upper: Box::new(build(&e.upper, label)?),
		}),
		Expression::Prefix(e) => Ast::Prefix(AstPrefix {
			operator: match &e.operator {
				PrefixOperator::Minus(_) => AstPrefixOperator::Negate(op("-")),
				PrefixOperator::Plus(_) => AstPrefixOperator::Plus(op("+")),
				PrefixOperator::Not(_) => AstPrefixOperator::Not(op("not")),
			},
			node: Box::new(build(&e.expression, label)?),
		}),
		Expression::Call(call) => {
			let mut segments: Vec<Fragment> =
				call.func.0.text().split("::").map(Fragment::internal).collect();
			let name = segments.pop().unwrap_or_else(|| Fragment::internal(""));
			Ast::CallFunction(AstCallFunction {
				token: op("("),
				function: MaybeQualifiedFunctionIdentifier {
					namespaces: segments,
					name,
				},
				arguments: AstTuple {
					token: op("("),
					nodes: all(&call.args, label)?,
				},
				full_fragment: op(""),
			})
		}
		Expression::Tuple(tuple) => Ast::Tuple(AstTuple {
			token: op("("),
			nodes: all(&tuple.expressions, label)?,
		}),
		Expression::List(list) => Ast::List(AstList {
			token: op("["),
			nodes: all(list.expressions.items(), label)?,
		}),
		Expression::Record(record) => Ast::Inline(AstInline {
			token: op("{"),
			keyed_values: record
				.fields
				.iter()
				.map(|(name, value)| {
					Ok(AstInlineKeyedValue {
						key: UnqualifiedIdentifier::new(name.clone()),
						value: Box::new(build(value, label)?),
					})
				})
				.collect::<Result<_, PrintError>>()?,
		}),
		Expression::Parameter(ParameterExpression::Ordinal {
			fragment,
		})
		| Expression::Parameter(ParameterExpression::Named {
			fragment,
		}) => variable(fragment),
		Expression::Variable(var) => variable(&var.fragment),
		Expression::If(if_expr) => Ast::If(AstIf {
			token: op("if"),
			condition: Box::new(build(&if_expr.condition, label)?),
			then_block: block(&if_expr.then_expr, label)?,
			else_ifs: if_expr
				.else_ifs
				.iter()
				.map(|else_if| {
					Ok(AstElseIf {
						token: op("else if"),
						condition: Box::new(build(&else_if.condition, label)?),
						then_block: block(&else_if.then_expr, label)?,
					})
				})
				.collect::<Result<_, PrintError>>()?,
			else_block: if_expr.else_expr.as_ref().map(|e| block(e, label)).transpose()?,
		}),
		Expression::Map(map) => Ast::Map(AstMap {
			token: op("map"),
			nodes: all(&map.expressions, label)?,
		}),
		Expression::Extend(extend) => Ast::Extend(AstExtend {
			token: op("extend"),
			nodes: all(&extend.expressions, label)?,
		}),
		Expression::IsVariant(e) => infix(
			InfixOperator::Equal(op("==")),
			build(&e.expression, label)?,
			Ast::Literal(AstLiteral::Text(AstLiteralText {
				fragment: e.variant_name.clone(),
				lifted: None,
			})),
		),
		Expression::FieldAccess(access) => {
			infix(InfixOperator::AccessTable(op(".")), build(&access.object, label)?, ident(&access.field))
		}
	})
}

fn op(text: &str) -> Fragment {
	Fragment::internal(text)
}

fn ident(name: &Fragment) -> Ast {
	Ast::Identifier(UnqualifiedIdentifier::new(name.clone()))
}

fn variable(fragment: &Fragment) -> Ast {
	Ast::Variable(AstVariable {
		token: fragment.clone(),
	})
}

fn infix(operator: InfixOperator, left: Ast, right: Ast) -> Ast {
	Ast::Infix(AstInfix {
		token: op(""),
		left: Box::new(left),
		operator,
		right: Box::new(right),
		full_fragment: op(""),
	})
}

fn binary(operator: InfixOperator, left: &Expression, right: &Expression, label: bool) -> Result<Ast, PrintError> {
	Ok(infix(operator, build(left, label)?, build(right, label)?))
}

fn all(exprs: &[Expression], label: bool) -> Result<Vec<Ast>, PrintError> {
	exprs.iter().map(|e| build(e, label)).collect()
}

fn block(expr: &Expression, label: bool) -> Result<AstBlock, PrintError> {
	Ok(AstBlock {
		token: op("{"),
		statements: vec![AstStatement {
			nodes: vec![build(expr, label)?],
			has_pipes: false,
			is_output: false,
			rql: op(""),
		}],
	})
}

fn literal(constant: &ConstantExpression, lifted: Option<u32>) -> AstLiteral {
	match constant {
		ConstantExpression::None {
			..
		} => AstLiteral::None(AstLiteralNone {
			fragment: op("none"),
			lifted,
		}),
		ConstantExpression::Bool {
			fragment,
		} => AstLiteral::Bool(AstLiteralBoolean {
			fragment: fragment.clone(),
			lifted,
		}),
		ConstantExpression::Number {
			fragment,
		} => AstLiteral::Number(AstLiteralNumber {
			fragment: fragment.clone(),
			lifted,
		}),
		ConstantExpression::Temporal {
			fragment,
		} => AstLiteral::Temporal(AstLiteralTemporal {
			fragment: fragment.clone(),
			lifted,
		}),
		ConstantExpression::Duration {
			fragment,
		} => AstLiteral::Duration(AstLiteralDuration {
			fragment: fragment.clone(),
			lifted,
		}),
		ConstantExpression::Text {
			fragment,
		} => AstLiteral::Text(AstLiteralText {
			fragment: fragment.clone(),
			lifted,
		}),
	}
}

fn cast_type(to: &TypeExpression, label: bool) -> Result<AstType, PrintError> {
	let base = match (&to.ty, &to.constraint) {
		(ValueType::Utf8 | ValueType::Blob, Some(Constraint::BytesMax(max))) => AstType::Parameterized {
			name: op(type_name(&to.ty).unwrap_or_default()),
			params: vec![number(usize::from(*max).to_string())],
		},
		(
			ValueType::Decimal {
				..
			},
			_,
		) if to.ty == ValueType::DECIMAL => AstType::Named(op("decimal")),
		(
			ValueType::Decimal {
				precision,
				scale,
			},
			_,
		) => AstType::Parameterized {
			name: op("decimal"),
			params: vec![number(precision.to_string()), number(scale.to_string())],
		},
		(
			ValueType::Digest {
				inner,
				accuracy,
			},
			_,
		) => {
			let inner = TypeExpression {
				fragment: op(""),
				ty: inner.map_or(ValueType::Any, ScalarType::value_type),
				optional: false,
				constraint: None,
			};
			let whole = accuracy / 1_000_000;
			let fraction = accuracy % 1_000_000;
			let accuracy = match fraction {
				0 => whole.to_string(),
				_ => format!("{whole}.{}", format!("{fraction:06}").trim_end_matches('0')),
			};
			AstType::Parameterized {
				name: op("digest"),
				params: vec![AstTypeParameter::Type(cast_type(&inner, label)?), number(accuracy)],
			}
		}
		(ty, _) => match type_name(ty) {
			Some(name) => AstType::Named(op(name)),
			None if label => AstType::Named(Fragment::internal(ty.to_string())),
			None => {
				return Err(PrintError::Unrepresentable {
					fragment: Fragment::internal(ty.to_string()),
				});
			}
		},
	};
	Ok(if to.optional {
		AstType::Optional(Box::new(base))
	} else {
		base
	})
}

fn number(text: String) -> AstTypeParameter {
	AstTypeParameter::Literal(AstLiteral::Number(AstLiteralNumber {
		fragment: Fragment::internal(text),
		lifted: None,
	}))
}

fn type_name(ty: &ValueType) -> Option<&'static str> {
	Some(match ty {
		ValueType::Bool => "bool",
		ValueType::Float32 => "float32",
		ValueType::Float64 => "float64",
		ValueType::Int8 => "int8",
		ValueType::Int16 => "int16",
		ValueType::Int32 => "int32",
		ValueType::Int64 => "int64",
		ValueType::Int128 => "int128",
		ValueType::Uint8 => "uint8",
		ValueType::Uint16 => "uint16",
		ValueType::Uint32 => "uint32",
		ValueType::Uint64 => "uint64",
		ValueType::Uint128 => "uint128",
		ValueType::Utf8 => "utf8",
		ValueType::Date => "date",
		ValueType::DateTime => "datetime",
		ValueType::Time => "time",
		ValueType::Duration => "duration",
		ValueType::Uuid4 => "uuid4",
		ValueType::Uuid7 => "uuid7",
		ValueType::IdentityId => "identityid",
		ValueType::Blob => "blob",
		_ => return None,
	})
}
