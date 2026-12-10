// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_codec::row::view::Row;
use reifydb_core::expression::{
	Expression,
	compound::IsVariantExpression,
	name::display_label,
	reference::{CallExpression, FieldAccessExpression},
};
use reifydb_routine_abi::{Function, context::FunctionContext};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	error::EvaluateError,
	tree::{
		Call, Construct, Kind, Node,
		bind::{Binder, base_type, bool_field, constant_of, operator::is_enum, typed_field},
	},
};

fn variant_column(e: &IsVariantExpression) -> String {
	match e.expression.as_ref() {
		Expression::Column(c) => c.0.name.text().to_string(),
		other => display_label(other).text().to_string(),
	}
}

fn list_item_type(items: &[Node]) -> Option<ValueType> {
	let first = items.first()?.field.1.value_type.clone()?;
	if matches!(first, ValueType::Any | ValueType::Option(_)) {
		return None;
	}
	items.iter().all(|item| item.field.1.value_type.as_ref() == Some(&first)).then_some(first)
}

fn argument_types(args: &[Node]) -> Result<Vec<(ValueType, bool)>, ValueError> {
	args.iter().map(|node| Ok((base_type(&node.field.1), node.is_nullable()))).collect()
}

fn routine_field(name: &str, function: &dyn Function, value_type: &ValueType) -> (String, FieldType) {
	if !function.propagates_options() && *value_type == ValueType::Option(Box::new(ValueType::Any)) {
		return (name.to_string(), FieldType::default());
	}
	typed_field(name, value_type.inner_type().clone(), value_type.is_option())
}

impl Binder<'_, '_> {
	pub(super) fn construct(
		&mut self,
		shape: Construct,
		items: Vec<&Expression>,
		fragment: &Fragment,
	) -> Result<Node, ValueError> {
		if matches!(shape, Construct::Tuple) && items.len() == 1 {
			return self.node(items[0]);
		}
		let name = fragment.text();
		if items.is_empty() {
			return Ok(constant_of(name, shape.value(vec![]))?);
		}
		let mut nodes = Vec::with_capacity(items.len());
		for item in items {
			nodes.push(self.node(item)?);
		}
		let item_type = match shape {
			Construct::List => list_item_type(&nodes),
			_ => None,
		};
		let field = match item_type {
			Some(item) => (name.to_string(), FieldType::from(ValueType::List(Box::new(item)))),
			None => (name.to_string(), FieldType::from(ValueType::Any)),
		};
		Ok(Node::new(
			Kind::Construct {
				shape,
				items: nodes,
			},
			field,
		)?)
	}

	pub(super) fn projection(&mut self, expressions: &[Expression]) -> Result<Node, ValueError> {
		if expressions.len() == 1 {
			return self.node(&expressions[0]);
		}
		let mut nodes = Vec::with_capacity(expressions.len());
		for expression in expressions {
			nodes.push(self.node(expression)?);
		}
		let field = match nodes.first() {
			Some(node) => node.field.clone(),
			None => bool_field("none", true),
		};
		Ok(Node::new(Kind::Projection(nodes), field)?)
	}

	pub(super) fn field_access(
		&mut self,
		expression: &Expression,
		access: &FieldAccessExpression,
	) -> Result<Node, ValueError> {
		let object = self.node(&access.object)?;
		let field = (display_label(expression).text().to_string(), object.field.1.clone());
		Ok(Node::new(
			Kind::FieldAccess {
				object: Box::new(object),
				field: access.field.text().to_string(),
			},
			field,
		)?)
	}

	pub(super) fn is_variant(&mut self, e: &IsVariantExpression) -> Result<Node, ValueError> {
		let column = variant_column(e);
		let name = e.fragment.text();
		let tag_column = self
			.layout
			.resolve(&format!("{column}_tag"))
			.or_else(|| self.layout.resolve(&column).filter(|index| self.layout.is_sumtype_tag(*index)));
		if let Some(index) = tag_column {
			let (_, field_type) = self.layout.field(index);
			let nullable = matches!(field_type.value_type, None | Some(ValueType::Option(_)));
			let uint8 = match field_type.value_type {
				Some(ValueType::Uint8) => true,
				Some(ValueType::Option(inner)) => *inner == ValueType::Uint8,
				_ => false,
			};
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

	pub(super) fn call(&mut self, expression: &Expression, call: &CallExpression) -> Result<Node, ValueError> {
		let name = call.func.0.text();
		assert!(
			self.ctx.symbols.get_function(name).is_none(),
			"UDF '{}' should have been hoisted to UdfEvalNode",
			name
		);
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
		let types = argument_types(&args)?;
		let input_types: Vec<ValueType> = types
			.iter()
			.map(|(value_type, optional)| match optional {
				true => ValueType::Option(Box::new(value_type.inner_type().clone())),
				false => value_type.clone(),
			})
			.collect();
		function.check_types(&call.func.0, &input_types)
			.map_err(|error| error.with_context(call.func.0.clone(), false))?;
		let declared = function.return_type_of(&types);
		let field = routine_field(display_label(expression).text(), function.as_ref(), &declared);
		let empty = Row::new(Default::default(), Default::default());
		let mut constants = Vec::with_capacity(args.len());
		for arg in &args {
			constants.push(match &arg.kind {
				Kind::Constant(_) => Some(arg.eval(&empty, self.ctx.statement)?),
				_ => None,
			});
		}
		let mut function_ctx = FunctionContext {
			fragment: call.func.0.clone(),
			identity: self.ctx.identity,
			runtime_context: self.ctx.runtime_context,
			statement: self.ctx.statement,
			input_types: &input_types,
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
				input_types,
				declared,
			}),
			field,
		)?)
	}
}

fn enum_as_text(node: Node) -> Result<Node, ValueError> {
	let Some(value_type) = node.field.1.value_type.as_ref().map(|value_type| value_type.inner_type().clone())
	else {
		return Ok(node);
	};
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

impl Construct {
	pub(crate) fn value(&self, items: Vec<Value>) -> Value {
		match self {
			Construct::Tuple => Value::Tuple(items),
			Construct::List => Value::List(items),
			Construct::Record(names) => Value::Record(names.iter().cloned().zip(items).collect()),
		}
	}
}
