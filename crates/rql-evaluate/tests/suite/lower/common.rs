// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fs, sync::Arc, thread};

use reifydb_codec::{
	result_set::cell_text,
	row::{layout::RowLayout, view::Row},
};
use reifydb_routine::function::in_process_functions_default;
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::{ClosureValue, SymbolTable, Variable},
	tree::row::RowExpr,
};
use reifydb_rql_expression::{
	AliasExpression, Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, ContainsExpression, DivExpression, EqExpression,
		GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression,
		MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{
		ElseIfExpression, IfExpression, IsVariantExpression, ListExpression, ListItems, MapExpression,
		PrefixExpression, PrefixOperator, TupleExpression,
	},
	constant::{AccessObjectExpression, CastExpression, ConstantExpression, TypeExpression},
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, FieldAccessExpression, IdentExpression, VariableExpression},
};
use reifydb_rql_plan::instruction::CompiledClosure;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		constraint::Constraint,
		identity::IdentityId,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

pub const COMPARE_OPS: [&str; 6] = ["==", "!=", "<", "<=", ">", ">="];
pub const ARITH_OPS: [&str; 5] = ["+", "-", "*", "/", "%"];

pub struct Env {
	params: Params,
	pub symbols: SymbolTable,
	routines: Routines,
	runtime_context: RuntimeContext,
	statement: StatementContext,
}

impl Env {
	pub fn new() -> Self {
		Self::with_symbols(SymbolTable::new())
	}

	pub fn with_symbols(symbols: SymbolTable) -> Self {
		Self {
			params: Params::None,
			symbols,
			routines: Routines::empty(),
			statement: StatementContext {
				time: Clock::Real.now(),
			},
			runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		}
	}

	pub fn with_params(params: Params) -> Self {
		Self {
			params,
			..Self::new()
		}
	}

	pub fn with_routines(routines: Routines, runtime_context: RuntimeContext) -> Self {
		Self {
			params: Params::None,
			symbols: SymbolTable::new(),
			routines,
			statement: StatementContext {
				time: runtime_context.clock.now(),
			},
			runtime_context,
		}
	}

	pub fn ctx(&self) -> EvalContext<'_> {
		EvalContext {
			target: None,
			take: None,
			params: &self.params,
			symbols: &self.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement: &self.statement,
			identity: IdentityId::root(),
		}
	}

	pub fn lowered(&self, expression: &Expression, input: Input) -> Result<Output, ValueError> {
		evaluate(&self.ctx(), &input, expression)
	}
}

pub type Column = (String, FieldType, Vec<Value>);

pub type Output = (String, FieldType, Vec<Value>);

#[derive(Clone)]
pub struct Input {
	pub layout: RowLayout,
	pub rows: Vec<Row>,
}

pub fn col(name: &str, value_type: ValueType, values: Vec<Value>) -> Column {
	(name.to_string(), FieldType::from(value_type), values)
}

pub fn masked(column: Column, defined: Vec<bool>) -> Column {
	let (name, field_type, values) = column;
	if !defined.contains(&false) {
		return (name, field_type, values);
	}
	let inner = field_type.value_type.clone();
	let values = values
		.into_iter()
		.zip(defined)
		.map(|(value, defined)| match defined {
			true => value,
			false => Value::none_of(inner.clone()),
		})
		.collect();
	(
		name,
		FieldType {
			optional: true,
			..field_type
		},
		values,
	)
}

pub fn bind(expression: &Expression, ctx: &EvalContext, input: &Input) -> Result<RowExpr, ValueError> {
	RowExpr::bind(expression, &input.layout, ctx)
}

pub fn evaluate(ctx: &EvalContext, input: &Input, expression: &Expression) -> Result<Output, ValueError> {
	run(&bind(expression, ctx, input)?, ctx, input)
}

pub fn run(expr: &RowExpr, ctx: &EvalContext, input: &Input) -> Result<Output, ValueError> {
	let values = input
		.rows
		.iter()
		.map(|row| expr.eval(row, ctx.statement))
		.collect::<Result<Vec<Value>, ValueError>>()?;
	Ok((expr.name().to_string(), expr.field_type()?, values))
}

pub fn batch(columns: Vec<Column>) -> Input {
	let layout = RowLayout::overlay(columns.iter().map(|(name, field_type, _)| (name.clone(), field_type.clone())))
		.unwrap();
	let count = columns.first().map_or(0, |(_, _, values)| values.len());
	let rows = (0..count)
		.map(|row| {
			Row::new(Default::default(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	Input {
		layout,
		rows,
	}
}

pub fn rows(count: usize) -> Input {
	batch(vec![col("filler", ValueType::Int32, vec![Value::Int32(0); count])])
}

pub fn strings(result: &Output) -> Vec<String> {
	result.2.iter().map(cell_text).collect()
}

pub fn frag(text: &str) -> Fragment {
	Fragment::internal(text)
}

pub fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(frag("t")),
		name: frag(name),
	}))
}

pub fn access(object: ColumnObject, name: &str) -> Expression {
	Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object,
			name: frag(name),
		},
	})
}

pub fn none() -> Expression {
	Expression::Constant(ConstantExpression::None {
		fragment: frag("none"),
	})
}

pub fn bool(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Bool {
		fragment: frag(text),
	})
}

pub fn number(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: frag(text),
	})
}

pub fn text(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Text {
		fragment: frag(text),
	})
}

pub fn temporal(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Temporal {
		fragment: frag(text),
	})
}

pub fn duration(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Duration {
		fragment: frag(text),
	})
}

pub fn and(left: Expression, right: Expression) -> Expression {
	Expression::And(AndExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: frag("and"),
	})
}

pub fn or(left: Expression, right: Expression) -> Expression {
	Expression::Or(OrExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: frag("or"),
	})
}

pub fn xor(left: Expression, right: Expression) -> Expression {
	Expression::Xor(XorExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: frag("xor"),
	})
}

pub fn not(inner: Expression) -> Expression {
	prefix(PrefixOperator::Not(frag("not")), inner)
}

pub fn prefix(operator: PrefixOperator, inner: Expression) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator,
		expression: Box::new(inner),
		fragment: frag("prefix"),
	})
}

pub fn compare(op: &str, left: Expression, right: Expression) -> Expression {
	let (left, right, fragment) = (Box::new(left), Box::new(right), frag(op));
	match op {
		"==" => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		"!=" => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		"<" => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		"<=" => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		">" => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		">=" => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		other => panic!("no compare operator {other}"),
	}
}

pub fn between(value: Expression, lower: Expression, upper: Expression) -> Expression {
	Expression::Between(BetweenExpression {
		value: Box::new(value),
		lower: Box::new(lower),
		upper: Box::new(upper),
		fragment: frag("between"),
	})
}

pub fn arith(op: &str, left: Expression, right: Expression) -> Expression {
	let (left, right, fragment) = (Box::new(left), Box::new(right), frag(op));
	match op {
		"+" => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		"-" => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		"*" => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		"/" => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		"%" => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
		other => panic!("no arithmetic operator {other}"),
	}
}

pub fn registry() -> Routines {
	in_process_functions_default(Routines::builder()).configure()
}

pub fn call(name: &str, args: Vec<Expression>) -> Expression {
	Expression::Call(CallExpression {
		func: IdentExpression(frag(name)),
		args,
		fragment: frag("call"),
		full_fragment: frag("call"),
	})
}

pub fn variable(text: &str) -> Expression {
	Expression::Variable(VariableExpression {
		fragment: frag(text),
	})
}

pub fn field_access(object: Expression, field: &str) -> Expression {
	Expression::FieldAccess(FieldAccessExpression {
		object: Box::new(object),
		field: frag(field),
		fragment: frag("."),
	})
}

pub fn alias(name: &str, inner: Expression) -> Expression {
	Expression::Alias(AliasExpression {
		alias: IdentExpression(frag(name)),
		expression: Box::new(inner),
		fragment: frag(":"),
	})
}

pub fn cast(inner: Expression, to: ValueType) -> Expression {
	Expression::Cast(CastExpression {
		fragment: frag("cast"),
		expression: Box::new(inner),
		to: TypeExpression {
			fragment: frag("type"),
			ty: to,
			optional: false,
			constraint: None,
		},
	})
}

pub fn cast_constrained(inner: Expression, to: ValueType, constraint: Constraint) -> Expression {
	Expression::Cast(CastExpression {
		fragment: frag("cast"),
		expression: Box::new(inner),
		to: TypeExpression {
			fragment: frag("type"),
			ty: to,
			optional: false,
			constraint: Some(constraint),
		},
	})
}

pub fn symbols(variables: Vec<(&str, Variable)>) -> SymbolTable {
	let mut symbols = SymbolTable::new();
	for (name, variable) in variables {
		symbols.set(name.to_string(), variable, false).unwrap();
	}
	symbols
}

pub fn result_set(columns: &[(&str, TypeSpec)], rows: Vec<Vec<Value>>) -> Variable {
	let layout = RowLayout::overlay(columns.iter().map(|(name, type_spec)| {
		(
			name.to_string(),
			FieldType {
				optional: type_spec.optional,
				..FieldType::from(type_spec.value_type.clone())
			},
		)
	}))
	.unwrap();
	let rows = rows.into_iter().map(|values| Row::new(Default::default(), values.into_iter().collect())).collect();
	Variable::rows(Arc::new(layout), Arc::new(rows))
}

pub fn closure() -> Variable {
	Variable::Closure(ClosureValue {
		def: CompiledClosure {
			parameters: vec![],
			body: vec![].into(),
			captures: vec![],
		},
		captured: HashMap::new(),
	})
}

pub fn in_list(value: Expression, items: Vec<Expression>, negated: bool) -> Expression {
	Expression::In(InExpression {
		value: Box::new(value),
		list: Box::new(Expression::Tuple(TupleExpression {
			expressions: items,
			fragment: frag("(..)"),
		})),
		negated,
		fragment: frag(if negated {
			"not in"
		} else {
			"in"
		}),
	})
}

pub fn conditional(
	condition: Expression,
	then_expr: Expression,
	else_ifs: Vec<(Expression, Expression)>,
	else_expr: Option<Expression>,
) -> Expression {
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then_expr),
		else_ifs: else_ifs
			.into_iter()
			.map(|(condition, then_expr)| ElseIfExpression {
				condition: Box::new(condition),
				then_expr: Box::new(then_expr),
				fragment: frag("else if"),
			})
			.collect(),
		else_expr: else_expr.map(Box::new),
		fragment: frag("if"),
	})
}

pub fn contains(value: Expression, items: Vec<Expression>) -> Expression {
	Expression::Contains(ContainsExpression {
		value: Box::new(value),
		list: Box::new(Expression::Tuple(TupleExpression {
			expressions: items,
			fragment: frag("(..)"),
		})),
		fragment: frag("contains"),
	})
}

pub fn is_variant(column_name: &str, tag: u8) -> Expression {
	Expression::IsVariant(IsVariantExpression {
		expression: Box::new(column(column_name)),
		sumtype_name: frag("shape"),
		variant_name: frag("circle"),
		tag,
		fragment: frag("is circle"),
	})
}

pub fn tuple(expressions: Vec<Expression>) -> Expression {
	Expression::Tuple(TupleExpression {
		expressions,
		fragment: frag("(..)"),
	})
}

pub fn list(expressions: Vec<Expression>) -> Expression {
	Expression::List(ListExpression {
		expressions: ListItems::Items(expressions),
		fragment: frag("[..]"),
	})
}

pub fn map(expressions: Vec<Expression>) -> Expression {
	Expression::Map(MapExpression {
		expressions,
		fragment: frag("map"),
	})
}

pub fn describe(result: &Result<Output, ValueError>) -> String {
	match result {
		Ok(output) => format!("{:?} {:?} {:?}", output.0, output.1, strings(output)),
		Err(error) => format!("{} {:?} {} {:?}", error.code, error.fragment.text(), error.message, error.notes),
	}
	.replace('\n', "\\n")
}

pub struct Recorded {
	answers: Vec<String>,
	next: usize,
}

impl Recorded {
	pub fn load(test: &str) -> Self {
		let path = format!("{}/tests/suite/lower/recorded/{test}.txt", env!("CARGO_MANIFEST_DIR"));
		let answers = fs::read_to_string(&path).unwrap().lines().map(str::to_string).collect();
		Self {
			answers,
			next: 0,
		}
	}

	pub fn inline(answers: &[&str]) -> Self {
		Self {
			answers: answers.iter().map(|answer| answer.to_string()).collect(),
			next: 0,
		}
	}

	pub fn old(&mut self, env: &Env, expression: &Expression, input: Input) -> Result<Output, ValueError> {
		self.answer(env.lowered(expression, input))
	}

	pub fn answer(&mut self, result: Result<Output, ValueError>) -> Result<Output, ValueError> {
		let expected = self.next();
		assert_eq!(describe(&result), expected, "recorded old answer {}", self.next);
		result
	}

	pub fn next(&mut self) -> String {
		self.next += 1;
		self.answers[self.next - 1].clone()
	}

	pub fn exhausted(&self) -> bool {
		self.next == self.answers.len()
	}
}

impl Drop for Recorded {
	fn drop(&mut self) {
		if !thread::panicking() {
			assert!(
				self.exhausted(),
				"only {} of {} recorded old answers were checked",
				self.next,
				self.answers.len()
			);
		}
	}
}

pub fn code_of(answer: &str) -> &str {
	answer.split(' ').next().unwrap()
}

pub fn name_of(answer: &str) -> String {
	let mut name = String::new();
	let mut chars = answer.strip_prefix('"').unwrap().chars();
	while let Some(c) = chars.next() {
		match c {
			'\\' => name.push(chars.next().unwrap()),
			'"' => break,
			other => name.push(other),
		}
	}
	name
}

pub fn values_of(answer: &str) -> Vec<String> {
	let list = &answer[answer.rfind(" [").unwrap() + 2..answer.len() - 1];
	if list.is_empty() {
		return vec![];
	}
	list.split(", ").map(|value| value.trim_matches('"').to_string()).collect()
}
