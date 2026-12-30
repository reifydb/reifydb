// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::context::FunctionContext;
use reifydb_rql_expression::{
	Expression,
	compound::IsVariantExpression,
	reference::{CallExpression, FieldAccessExpression},
};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, size::TypeSize, type_spec::TypeSpec},
	},
};

use crate::{
	error::EvaluateError,
	tree::{
		Call, Construct, Kind, Node,
		bind::{Binder, bool_field, constant_of, operator::is_enum, typed_field},
		eval::Run,
	},
};

fn variant_column(e: &IsVariantExpression) -> String {
	match e.expression.as_ref() {
		Expression::Column(c) => c.0.name.text().to_string(),
		other => display_label(other).text().to_string(),
	}
}

fn argument_types(args: &[Node]) -> Vec<TypeSpec> {
	args.iter()
		.map(|node| TypeSpec {
			value_type: node.field.1.value_type.clone(),
			optional: node.is_nullable(),
		})
		.collect()
}

fn routine_field(name: &str, declared: &TypeSpec) -> (String, FieldType) {
	typed_field(name, declared.value_type.clone(), declared.optional)
}

impl Binder<'_, '_> {
	pub(crate) fn construct(
		&mut self,
		shape: Construct,
		items: Vec<&Expression>,
		fragment: &Fragment,
	) -> Result<Node, ValueError> {
		if matches!(shape, Construct::Tuple) && items.len() == 1 {
			return self.node(items[0]);
		}
		if matches!(shape, Construct::Tuple) {
			TypeSize::of_elements(items.len()).check(fragment)?;
		}
		let name = fragment.text();
		if items.is_empty() {
			let built = shape.built(&[]);
			return Ok(constant_of(name, shape.value(vec![], built))?);
		}
		let mut types = Vec::with_capacity(items.len());
		let mut built_items = Vec::with_capacity(items.len());
		for item in items {
			let node = self.node(item)?;
			types.push(ItemType::of(&node));
			built_items.push(node.into_item());
		}
		let built = shape.built(&types);
		Ok(Node::new(
			Kind::Construct {
				shape,
				items: built_items,
				built: built.clone(),
			},
			(name.to_string(), FieldType::from(built)),
		)?)
	}

	pub(crate) fn projection(&mut self, expressions: &[Expression]) -> Result<Node, ValueError> {
		if expressions.len() == 1 {
			return self.node(&expressions[0]);
		}
		let mut nodes = Vec::with_capacity(expressions.len());
		for expression in expressions {
			nodes.push(self.node(expression)?);
		}
		let (field, untyped) = match nodes.first() {
			Some(node) => (node.field.clone(), node.is_untyped()),
			None => (bool_field("none", true), false),
		};
		match untyped {
			true => Node::untyped(Kind::Projection(nodes), &field.0),
			false => Node::new(Kind::Projection(nodes), field),
		}
	}

	pub(crate) fn field_access(
		&mut self,
		expression: &Expression,
		access: &FieldAccessExpression,
	) -> Result<Node, ValueError> {
		let object = self.node(&access.object)?;
		let untyped = object.is_untyped();
		let field = (display_label(expression).text().to_string(), object.field.1.clone());
		let kind = Kind::FieldAccess {
			object: Box::new(object),
			field: access.field.text().to_string(),
		};
		match untyped {
			true => Node::untyped(kind, &field.0),
			false => Node::new(kind, field),
		}
	}

	pub(crate) fn is_variant(&mut self, e: &IsVariantExpression) -> Result<Node, ValueError> {
		let column = variant_column(e);
		let name = e.fragment.text();
		let tag_column = self
			.layout
			.resolve(&format!("{column}_tag"))
			.or_else(|| self.layout.resolve(&column).filter(|index| self.layout.is_sumtype_tag(*index)));
		if let Some(index) = tag_column {
			let (_, field_type) = self.layout.field(index);
			let nullable = field_type.optional;
			let uint8 = field_type.value_type == ValueType::Uint8;
			if uint8 {
				return Node::new(
					Kind::IsVariant {
						slot: self.slot(index)?,
						tag: e.tag,
					},
					bool_field(name, nullable),
				);
			}
		}
		constant_of(
			name,
			Value::None {
				inner: ValueType::Bool,
			},
		)
	}

	pub(crate) fn call(&mut self, expression: &Expression, call: &CallExpression) -> Result<Node, ValueError> {
		let name = call.func.0.text();
		if self.ctx.symbols.get_function(name).is_some() {
			return Err(EvaluateError::UserFunctionNotCallable {
				name: name.to_string(),
				fragment: call.func.0.clone(),
			}
			.into());
		}
		let function = self.ctx.routines.get_scalar_function(name).ok_or_else(|| -> ValueError {
			EvaluateError::UnknownFunction {
				name: name.to_string(),
				fragment: call.func.0.clone(),
			}
			.into()
		})?;
		function.arity().check(&call.func.0, call.args.len()).map_err(ValueError::from)?;
		let type_indexes = function.type_argument_indexes();
		let mut args = Vec::with_capacity(call.args.len());
		for (index, arg) in call.args.iter().enumerate() {
			let node = match arg {
				Expression::Column(column) if type_indexes.contains(&index) => {
					match ValueType::from_str(column.0.name.text()) {
						Ok(ty) => constant_of(column.0.name.text(), Value::Type(ty))?,
						Err(_) => self.node(arg)?,
					}
				}
				_ => self.node(arg)?,
			};
			args.push(enum_as_text(node)?);
		}
		let types = argument_types(&args);
		let input_types: Vec<ValueType> = types.iter().map(|type_spec| type_spec.value_type.clone()).collect();
		function.check_types(&call.func.0, &input_types)
			.map_err(|error| error.with_context(call.func.0.clone(), false))?;
		let declared = function.return_type_of(&types);
		let field = routine_field(display_label(expression).text(), &declared);
		let empty = Row::new(Default::default(), Default::default());
		let run = Run {
			statement: self.ctx.statement,
			memory: self.ctx.symbols.memory(),
		};
		let mut constants = Vec::with_capacity(args.len());
		for arg in &args {
			constants.push(match &arg.kind {
				Kind::Constant(_) => Some(arg.eval(&empty, &run)?),
				_ => None,
			});
		}
		let mut function_ctx = FunctionContext {
			fragment: call.func.0.clone(),
			identity: self.ctx.identity,
			runtime_context: self.ctx.runtime_context,
			statement: self.ctx.statement,
			input_types: &types,
		};
		let constants: Vec<Option<&Value>> = constants.iter().map(Option::as_ref).collect();
		let prepared = function
			.prepare(&mut function_ctx, &constants)
			.map_err(|error| error.with_context(call.func.0.clone(), false))?;
		Ok(Node::new(
			Kind::Call(Call {
				function,
				args,
				fragment: call.func.0.clone(),
				identity: self.ctx.identity,
				runtime_context: self.ctx.runtime_context.clone(),
				prepared,
				input_types: types,
				declared,
			}),
			field,
		)?)
	}
}

fn enum_as_text(node: Node) -> Result<Node, ValueError> {
	let value_type = node.field.1.value_type.clone();
	if !is_enum(&value_type) {
		return Ok(node);
	}
	let field = typed_field(&node.field.0, ValueType::Utf8, node.is_nullable());
	Node::new(
		Kind::Widen {
			inner: Box::new(node),
			target: ValueType::Utf8,
		},
		field,
	)
}

struct ItemType {
	spec: TypeSpec,
	untyped: bool,
}

impl ItemType {
	fn of(node: &Node) -> Self {
		Self {
			spec: TypeSpec {
				value_type: node.field.1.value_type.clone(),
				optional: node.is_nullable(),
			},
			untyped: node.is_untyped(),
		}
	}
}

impl Construct {
	fn built(&self, items: &[ItemType]) -> ValueType {
		match self {
			Construct::List => ValueType::list(TypeSpec {
				value_type: ValueType::list_element_of(
					items.iter()
						.filter(|item| !item.untyped)
						.map(|item| item.spec.value_type.clone()),
				),
				optional: items.iter().any(|item| item.spec.optional || item.untyped),
			}),
			Construct::Tuple => ValueType::tuple(items.iter().map(|item| item.spec.clone()).collect()),
			Construct::Record(names) => ValueType::record(
				names.iter().cloned().zip(items.iter().map(|item| item.spec.clone())).collect(),
			),
		}
	}

	pub(crate) fn value(&self, items: Vec<Value>, built: ValueType) -> Value {
		match (self, built) {
			(Construct::Tuple, ValueType::Tuple(types)) => Value::Tuple(items, types),
			(Construct::List, ValueType::List(element)) => Value::List(items, element),
			(Construct::Record(names), ValueType::Record(fields)) => {
				Value::Record(names.iter().cloned().zip(items).collect(), fields)
			}
			(_, built) => unreachable!("a construct builds its own composite type, not {built:?}"),
		}
	}
}
