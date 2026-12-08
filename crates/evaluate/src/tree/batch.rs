// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::{Expression, name::display_label, reference::CallExpression},
	internal_error,
	value::column::{arith::length_mismatch, factory::rename, nulls::split_nulls},
};
use reifydb_routine_abi::{Function, context::FunctionContext, value_call::rows_batch};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};

use crate::{
	expression::{compile::type_column, context::EvalContext},
	tree::{
		Kind, Layout, Plan, Ready, ResolvedExpr, Tree,
		bind::{Stop, bind},
		cell::Sink,
	},
};

enum Output<'r> {
	Done((FieldRef, ArrayRef)),
	Rows {
		tree: &'r Tree,
		views: Vec<ColumnView<'r>>,
		sink: Sink,
		statement: &'r StatementContext,
	},
}

fn row_count(ctx: &EvalContext) -> usize {
	let rows = match ctx.batch.num_columns() {
		0 => ctx.row_count,
		_ => ctx.batch.num_rows(),
	};
	match ctx.take {
		Some(take) if take < rows => take,
		_ => rows,
	}
}

impl ResolvedExpr {
	pub fn evaluate_each(
		ctx: &EvalContext,
		expressions: &[&ResolvedExpr],
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let pairs: Vec<(&ResolvedExpr, &EvalContext)> =
			expressions.iter().map(|expression| (*expression, ctx)).collect();
		Self::evaluate_each_in(&pairs)
	}

	pub fn evaluate_each_in(
		pairs: &[(&ResolvedExpr, &EvalContext)],
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let Some((_, first)) = pairs.first() else {
			return Ok(Vec::new());
		};
		let rows = row_count(first);
		if let Some((_, other)) = pairs.iter().find(|(_, ctx)| row_count(ctx) != rows) {
			return Err(internal_error!(
				"expressions evaluated together must share a row count, got {} and {}",
				rows,
				row_count(other)
			));
		}
		let readies: Vec<Arc<Ready>> = pairs.iter().map(|(expression, ctx)| expression.ready(ctx)).collect();
		let mut outputs = Vec::with_capacity(readies.len());
		for (ready, (_, ctx)) in readies.iter().zip(pairs) {
			outputs.push(match &ready.plan {
				Plan::Failed(diagnostic) => return Err(ValueError(diagnostic.clone())),
				Plan::Direct(direct) => Output::Done(direct.evaluate(ctx)?),
				Plan::Spliced(spliced) => Output::Done(spliced.evaluate(ctx)?),
				Plan::Tree(tree) => match (&tree.root.kind, tree.reads.as_slice()) {
					(Kind::Slot(_), [index]) => {
						let array = ctx.batch.column(*index);
						let array = match rows < array.len() {
							true => array.slice(0, rows),
							false => array.clone(),
						};
						Output::Done((tree.field().clone(), array))
					}
					_ => Output::Rows {
						tree,
						views: tree
							.reads
							.iter()
							.map(|index| {
								ColumnView::try_from((
									ctx.batch.column(*index),
									ctx.batch.schema_ref().field(*index),
								))
							})
							.collect::<Result<Vec<_>, ValueError>>()?,
						sink: Sink::new(&tree.root.shape, rows),
						statement: ctx.statement,
					},
				},
			});
		}
		for index in 0..rows {
			for output in &mut outputs {
				if let Output::Rows {
					tree,
					views,
					sink,
					statement,
				} = output
				{
					let row = Row::new(
						Default::default(),
						views.iter().map(|view| view.get_value(index)).collect(),
					);
					sink.push(tree.eval(&row, statement)?)?;
				}
			}
		}
		let mut columns = Vec::with_capacity(outputs.len());
		for output in outputs {
			columns.push(match output {
				Output::Done(column) => column,
				Output::Rows {
					tree,
					sink,
					..
				} => {
					let column = sink.finish(tree.field());
					if !Arc::ptr_eq(&column.0, tree.field()) {
						return Err(internal_error!(
							"expression {} built {} where its type is {}",
							tree.field().name(),
							column.1.data_type(),
							tree.field().data_type()
						));
					}
					column
				}
			});
		}
		Ok(columns)
	}
}

impl ResolvedExpr {
	pub fn bind_field(&self, layout: &Layout, ctx: &EvalContext) -> Result<FieldRef, ValueError> {
		bound_field(&self.expression, self.operator, layout, ctx)
	}
}

fn bound_field(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	match bind(expression, layout, ctx) {
		Ok(tree) => Ok(tree.field().clone()),
		Err(Stop::Error(error)) => Err(error),
		Err(Stop::RowChanging) => match expression {
			Expression::Call(_) => direct_field(expression, operator, layout, ctx),
			Expression::Alias(alias) if matches!(alias.expression.as_ref(), Expression::Call(_)) => {
				direct_field(expression, operator, layout, ctx)
			}
			_ => spliced_field(expression, operator, layout, ctx),
		},
	}
}

fn direct_field(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	let direct = Direct::new(ctx, operator, expression)?;
	direct.function.arity().check(&direct.call.func.0, direct.call.args.len())?;
	let mut types = Vec::with_capacity(direct.arguments.len());
	for (argument, expression) in direct.arguments.iter().zip(&direct.call.args) {
		let column = match argument {
			Argument::Resolved(_) => {
				let field = bound_field(expression, operator, layout, ctx)?;
				let array = new_empty_array(field.data_type());
				(field, array)
			}
			Argument::Type(ty, fragment) => type_column(0, ty, fragment),
		};
		types.push(column_type(&column)?);
	}
	let output = direct.function.generate_output(&direct.call.func.0, &types);
	let generated = rows_batch(&output, &[])?;
	let Some(field) = generated.schema_ref().fields().first() else {
		return Err(internal_error!("{} declared no output column", direct.label));
	};
	let column = rename((field.clone(), new_empty_array(field.data_type())), &direct.label);
	Ok(match &direct.alias {
		Some(alias) => rename(column, alias).0,
		None => column.0,
	})
}

fn spliced_field(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	let mut found = Vec::new();
	collect(ctx, expression, &mut found);
	let mut fields: Vec<FieldRef> = layout.batch().schema_ref().fields().iter().cloned().collect();
	for call in found {
		let field = direct_field(&Expression::Call(call.clone()), operator, layout, ctx)?;
		fields.push(rename((field.clone(), new_empty_array(field.data_type())), &splice_key(&call)).0);
	}
	let spliced = Layout::of(Arc::new(Schema::new(fields)));
	match bind(expression, &spliced, ctx) {
		Ok(tree) => Ok(tree.field().clone()),
		Err(Stop::Error(error)) => Err(error),
		Err(Stop::RowChanging) => Err(nested(operator)),
	}
}

fn column_type(column: &(FieldRef, ArrayRef)) -> Result<(ValueType, bool), ValueError> {
	Ok((ColumnView::try_from(&split_nulls(column.clone())?.0)?.get_type(), column.0.is_nullable()))
}

enum Argument {
	Resolved(ResolvedExpr),
	Type(ValueType, Fragment),
}

pub(crate) struct Direct {
	call: CallExpression,
	function: Arc<dyn Function>,
	label: String,
	alias: Option<String>,
	arguments: Vec<Argument>,
}

impl Direct {
	pub(crate) fn new(
		ctx: &EvalContext,
		operator: &'static str,
		expression: &Expression,
	) -> Result<Self, ValueError> {
		let (call, alias) = match expression {
			Expression::Call(call) => (call, None),
			Expression::Alias(alias) => match alias.expression.as_ref() {
				Expression::Call(call) => (call, Some(alias.alias.name().to_string())),
				_ => return Err(nested(operator)),
			},
			_ => return Err(nested(operator)),
		};
		let function = ctx
			.routines
			.get_scalar_function(call.func.0.text())
			.ok_or_else(|| internal_error!("{}: row-changing routine vanished", operator))?;
		let indexes = function.type_argument_indexes();
		let arguments = call
			.args
			.iter()
			.enumerate()
			.map(|(index, arg)| match arg {
				Expression::Column(column) if indexes.contains(&index) => {
					match ValueType::from_str(column.0.name.text()) {
						Ok(ty) => Argument::Type(ty, column.0.name.clone()),
						Err(_) => Argument::Resolved(ResolvedExpr::new(arg.clone(), operator)),
					}
				}
				_ => Argument::Resolved(ResolvedExpr::new(arg.clone(), operator)),
			})
			.collect();
		Ok(Self {
			call: call.clone(),
			function,
			label: display_label(&Expression::Call(call.clone())).text().to_string(),
			alias,
			arguments,
		})
	}

	pub(crate) fn evaluate(&self, ctx: &EvalContext) -> Result<(FieldRef, ArrayRef), ValueError> {
		self.function.arity().check(&self.call.func.0, self.call.args.len())?;
		let mut columns = Vec::with_capacity(self.arguments.len());
		for argument in &self.arguments {
			columns.push(match argument {
				Argument::Resolved(resolved) => resolved.evaluate(ctx)?,
				Argument::Type(ty, fragment) => {
					type_column(ctx.take.unwrap_or(ctx.row_count), ty, fragment)
				}
			});
		}
		let types = columns.iter().map(column_type).collect::<Result<Vec<(ValueType, bool)>, ValueError>>()?;
		let input_types: Vec<ValueType> = types
			.iter()
			.map(|(value_type, optional)| match optional {
				true => ValueType::Option(Box::new(value_type.inner_type().clone())),
				false => value_type.clone(),
			})
			.collect();
		let output = self.function.generate_output(&self.call.func.0, &types);
		let rows = match first_row(&columns)? {
			None => Vec::new(),
			Some(values)
				if self.function.propagates_options()
					&& values.iter().any(|value| matches!(value, Value::None { .. })) =>
			{
				vec![Row::new(
					Default::default(),
					output.iter()
						.map(|(_, value_type)| Value::none_of(value_type.inner_type().clone()))
						.collect(),
				)]
			}
			Some(values) => {
				let mut function_ctx = FunctionContext {
					fragment: self.call.func.0.clone(),
					identity: ctx.identity,
					runtime_context: ctx.runtime_context,
					statement: ctx.statement,
					input_types: &input_types,
				};
				self.function
					.generate(&mut function_ctx, &values)
					.map_err(|error| error.with_context(self.call.func.0.clone(), false))?
			}
		};
		let generated = rows_batch(&output, &rows)?;
		let Some(array) = generated.columns().first() else {
			return Err(internal_error!("{} declared no output column", self.label));
		};
		let result = rename((generated.schema_ref().fields()[0].clone(), array.clone()), &self.label);
		Ok(match &self.alias {
			Some(alias) => rename(result, alias),
			None => result,
		})
	}
}

fn first_row(columns: &[(FieldRef, ArrayRef)]) -> Result<Option<Vec<Value>>, ValueError> {
	let mut values = Vec::with_capacity(columns.len());
	for column in columns {
		let view = ColumnView::try_from(column)?;
		if view.len() == 0 {
			return Ok(None);
		}
		values.push(view.get_value(0));
	}
	Ok(Some(values))
}

pub(crate) fn nested(operator: &str) -> ValueError {
	internal_error!("{}: a routine that changes the row count must be the whole expression", operator)
}

pub(crate) fn splice_key(call: &CallExpression) -> String {
	format!("__row_changing {call:?}")
}

pub(crate) struct Spliced {
	calls: Vec<(String, Fragment, Direct)>,
	inner: ResolvedExpr,
}

impl Spliced {
	pub(crate) fn new(
		ctx: &EvalContext,
		operator: &'static str,
		expression: &Expression,
	) -> Result<Self, ValueError> {
		let mut found = Vec::new();
		collect(ctx, expression, &mut found);
		let mut calls = Vec::with_capacity(found.len());
		for call in found {
			let direct = Direct::new(ctx, operator, &Expression::Call(call.clone()))?;
			calls.push((splice_key(&call), call.func.0.clone(), direct));
		}
		Ok(Self {
			calls,
			inner: ResolvedExpr::new(expression.clone(), operator),
		})
	}

	pub(crate) fn evaluate(&self, ctx: &EvalContext) -> Result<(FieldRef, ArrayRef), ValueError> {
		let mut columns: Vec<(FieldRef, ArrayRef)> = ctx
			.batch
			.schema_ref()
			.fields()
			.iter()
			.cloned()
			.zip(ctx.batch.columns().iter().cloned())
			.collect();
		for (key, fragment, direct) in &self.calls {
			let (field, array) = direct.evaluate(ctx)?;
			if array.len() != ctx.row_count {
				return Err(length_mismatch(array.len(), ctx.row_count, fragment));
			}
			columns.push(rename((field, array), key));
		}
		let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = columns.into_iter().unzip();
		let batch = RecordBatch::try_new_with_options(
			Arc::new(Schema::new(fields)),
			arrays,
			&RecordBatchOptions::new().with_row_count(Some(ctx.row_count)),
		)
		.map_err(|err| internal_error!("splice: {}", err))?;
		let mut spliced = ctx.with_eval(batch, ctx.row_count);
		spliced.target = ctx.target.clone();
		spliced.take = ctx.take;
		self.inner.evaluate(&spliced)
	}
}

fn collect(ctx: &EvalContext, expression: &Expression, found: &mut Vec<CallExpression>) {
	if let Expression::Call(call) = expression
		&& ctx.routines
			.get_scalar_function(call.func.0.text())
			.is_some_and(|function| function.changes_row_count())
	{
		found.push(call.clone());
		return;
	}
	for child in children(expression) {
		collect(ctx, child, found);
	}
}

fn children(expression: &Expression) -> Vec<&Expression> {
	match expression {
		Expression::Alias(e) => vec![&e.expression],
		Expression::Cast(e) => vec![&e.expression],
		Expression::Prefix(e) => vec![&e.expression],
		Expression::Add(e) => vec![&e.left, &e.right],
		Expression::Sub(e) => vec![&e.left, &e.right],
		Expression::Mul(e) => vec![&e.left, &e.right],
		Expression::Div(e) => vec![&e.left, &e.right],
		Expression::Rem(e) => vec![&e.left, &e.right],
		Expression::Equal(e) => vec![&e.left, &e.right],
		Expression::NotEqual(e) => vec![&e.left, &e.right],
		Expression::LessThan(e) => vec![&e.left, &e.right],
		Expression::LessThanEqual(e) => vec![&e.left, &e.right],
		Expression::GreaterThan(e) => vec![&e.left, &e.right],
		Expression::GreaterThanEqual(e) => vec![&e.left, &e.right],
		Expression::And(e) => vec![&e.left, &e.right],
		Expression::Or(e) => vec![&e.left, &e.right],
		Expression::Xor(e) => vec![&e.left, &e.right],
		Expression::Between(e) => vec![&e.value, &e.lower, &e.upper],
		Expression::In(e) => vec![&e.value, &e.list],
		Expression::Contains(e) => vec![&e.value, &e.list],
		Expression::Call(e) => e.args.iter().collect(),
		Expression::Tuple(e) => e.expressions.iter().collect(),
		Expression::List(e) => e.expressions.iter().collect(),
		Expression::Record(e) => e.fields.iter().map(|(_, expression)| expression).collect(),
		Expression::Map(e) => e.expressions.iter().collect(),
		Expression::Extend(e) => e.expressions.iter().collect(),
		Expression::FieldAccess(e) => vec![&e.object],
		Expression::If(e) => {
			let mut all: Vec<&Expression> = vec![&e.condition, &e.then_expr];
			for else_if in &e.else_ifs {
				all.push(&else_if.condition);
				all.push(&else_if.then_expr);
			}
			all.extend(e.else_expr.as_deref());
			all
		}
		Expression::AccessSource(_)
		| Expression::Column(_)
		| Expression::Constant(_)
		| Expression::Type(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => vec![],
		Expression::IsVariant(e) => vec![&e.expression],
	}
}
