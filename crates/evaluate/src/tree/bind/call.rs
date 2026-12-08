// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use arrow_schema::FieldRef;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::{
		Expression,
		compound::IsVariantExpression,
		name::display_label,
		reference::{CallExpression, FieldAccessExpression},
	},
	value::column::{factory, nulls::split_nulls},
};
use reifydb_routine_abi::{Function, context::FunctionContext};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		system_columns::resolve_column,
		value_type::{
			ValueType,
			field::{FieldType, from_field, is_sumtype_tag, to_field},
		},
	},
};

use crate::{
	error::EvaluateError,
	expression::compile::type_column,
	tree::{
		Call, Construct, Kind, Node,
		batch::splice_key,
		bind::{Binder, Stop, bool_field, constant_of, empty_of, operator::is_enum, typed_field},
	},
};

fn variant_column(e: &IsVariantExpression) -> String {
	match e.expression.as_ref() {
		Expression::Column(c) => c.0.name.text().to_string(),
		other => display_label(other).text().to_string(),
	}
}

fn argument_types(args: &[Node]) -> Result<Vec<(ValueType, bool)>, ValueError> {
	args.iter()
		.map(|node| {
			Ok((
				ColumnView::try_from(&split_nulls(empty_of(&node.field))?.0)?.get_type(),
				node.is_nullable(),
			))
		})
		.collect()
}

fn routine_field(name: &str, function: &dyn Function, value_type: &ValueType) -> FieldRef {
	if !function.propagates_options() && *value_type == ValueType::Option(Box::new(ValueType::Any)) {
		return Arc::new(to_field(name, &FieldType::default()));
	}
	typed_field(name, value_type.inner_type().clone(), value_type.is_option())
}

impl Binder<'_, '_> {
	pub(super) fn construct(
		&mut self,
		shape: Construct,
		items: Vec<&Expression>,
		fragment: &Fragment,
	) -> Result<Node, Stop> {
		if matches!(shape, Construct::Tuple) && items.len() == 1 {
			return self.node(items[0]);
		}
		let name = fragment.text();
		if items.is_empty() {
			return Ok(constant_of(&factory::any(name, [shape.value(vec![])]))?);
		}
		let mut nodes = Vec::with_capacity(items.len());
		for item in items {
			nodes.push(self.node(item)?);
		}
		let (field, _) = factory::any(name, []);
		Ok(Node::new(
			Kind::Construct {
				shape,
				items: nodes,
			},
			field,
		)?)
	}

	pub(super) fn projection(&mut self, expressions: &[Expression]) -> Result<Node, Stop> {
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
	) -> Result<Node, Stop> {
		let object = self.node(&access.object)?;
		let field = Arc::new(object.field.as_ref().clone().with_name(display_label(expression).text()));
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
		let batch = self.layout.batch();
		let tag_column = resolve_column(batch, &format!("{column}_tag")).or_else(|| {
			resolve_column(batch, &column).filter(|index| is_sumtype_tag(self.layout.field(*index)))
		});
		if let Some(index) = tag_column {
			let field = self.layout.field(index);
			let nullable = field.is_nullable();
			let uint8 = match from_field(field)?.value_type {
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
		constant_of(&factory::none_typed(name, ValueType::Bool, 1))
	}

	pub(super) fn call(&mut self, expression: &Expression, call: &CallExpression) -> Result<Node, Stop> {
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
		if function.changes_row_count() {
			return match resolve_column(self.layout.batch(), &splice_key(call)) {
				Some(index) => {
					let field = Arc::new(
						self.layout
							.field(index)
							.as_ref()
							.clone()
							.with_name(display_label(expression).text()),
					);
					Ok(Node::new(Kind::Slot(self.slot(index)?), field)?)
				}
				None => Err(Stop::RowChanging {
					name: name.to_string(),
					fragment: call.full_fragment_owned(),
				}),
			};
		}
		function.arity().check(&call.func.0, call.args.len()).map_err(ValueError::from)?;
		let type_indexes = function.type_argument_indexes();
		let mut args = Vec::with_capacity(call.args.len());
		for (index, arg) in call.args.iter().enumerate() {
			let node = match arg {
				Expression::Column(column) if type_indexes.contains(&index) => {
					match ValueType::from_str(column.0.name.text()) {
						Ok(ty) => constant_of(&type_column(1, &ty, &column.0.name))?,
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
	let Some(value_type) = from_field(&node.field)?.value_type.map(|value_type| value_type.inner_type().clone())
	else {
		return Ok(node);
	};
	if !is_enum(&value_type) {
		return Ok(node);
	}
	let field = typed_field(node.field.name(), ValueType::Utf8, node.is_nullable());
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
