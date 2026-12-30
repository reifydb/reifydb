// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, names::NameLookup},
	view::RowSlot,
};
use reifydb_flow::aggregate::{enum_is_not_a_number, synthetic_aggregate_column_name};
use reifydb_model::{
	error::{
		CoreError,
		diagnostic::{operation, query},
	},
	internal_error,
};
use reifydb_routine_abi::{Accumulator, context::FunctionContext, error::RoutineError};
use reifydb_rql_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_rql_expression::Expression;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use crate::vm::volcano::{
	aggregate::{AggregateSlot, Projection, SlotInput},
	query::{QueryContext, eval_context_from_query},
};

pub(crate) enum SlotRead {
	Slot(RowSlot),
	Input(usize),
}

pub(crate) struct BoundSlot {
	pub(crate) read: SlotRead,
	pub(crate) accumulator: Box<dyn Accumulator>,
	pub(crate) output: FieldType,
}

pub(crate) enum Output {
	Group(usize),
	Computed(RowExpr),
}

pub(crate) struct GroupKey {
	pub(crate) slot: RowSlot,
	pub(crate) key_type: ValueType,
}

pub(crate) struct ParsedAggregate {
	pub(crate) keys: Vec<String>,
	pub(crate) projections: Vec<Projection>,
	pub(crate) slots: Vec<AggregateSlot>,
	pub(crate) inputs: Vec<Expression>,
}

pub(crate) struct BoundAggregate {
	pub(crate) keys: Vec<GroupKey>,
	pub(crate) inputs: Vec<RowExpr>,
	pub(crate) slots: Vec<BoundSlot>,
	pub(crate) outputs: Vec<Output>,
	pub(crate) layout: RowLayout,
	pub(crate) unbound: Option<ValueError>,
}

pub(crate) fn bind_aggregate(
	parsed: ParsedAggregate,
	layout: &RowLayout,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<BoundAggregate, ValueError> {
	let mut binder = Binder::new(layout, context);
	let keys = binder.bind_keys(&parsed.keys, &parsed.projections);
	let inputs = binder.bind_inputs(&parsed.inputs);
	let (slots, slot_layout) = binder.bind_slots(parsed.slots, &inputs, rx)?;
	let (outputs, layout) = binder.bind_outputs(parsed.projections, &parsed.keys, &slot_layout)?;
	let inputs = drop_unbound(inputs);
	let bound = BoundAggregate {
		keys,
		inputs,
		slots,
		outputs,
		layout,
		unbound: binder.unbound.first,
	};
	Ok(bound)
}

struct Unbound {
	first: Option<ValueError>,
}

impl Unbound {
	fn keep<T>(&mut self, result: Result<T, ValueError>) -> Option<T> {
		match result {
			Ok(value) => Some(value),
			Err(error) => {
				self.first.get_or_insert(error);
				None
			}
		}
	}
}

struct Binder<'a> {
	layout: &'a RowLayout,
	context: &'a QueryContext,
	eval: EvalContext<'a>,
	unbound: Unbound,
}

struct GroupColumns<'a> {
	keys: NameLookup<'a>,
	layout: &'a RowLayout,
}

#[derive(Default)]
struct BoundOutputs {
	outputs: Vec<Output>,
	columns: Vec<(String, FieldType)>,
}

impl<'a> Binder<'a> {
	fn new(layout: &'a RowLayout, context: &'a QueryContext) -> Self {
		Self {
			layout,
			context,
			eval: eval_context_from_query(context),
			unbound: Unbound {
				first: None,
			},
		}
	}

	fn bind_keys(&mut self, keys: &[String], projections: &[Projection]) -> Vec<GroupKey> {
		let found = bind_group_keys(keys, projections, self.layout);
		let kept = self.unbound.keep(found);
		kept.unwrap_or_default()
	}

	fn bind_inputs(&mut self, expressions: &[Expression]) -> Vec<Option<RowExpr>> {
		expressions
			.iter()
			.map(|expression| self.unbound.keep(RowExpr::bind(expression, self.layout, &self.eval)))
			.collect()
	}

	fn bind_slots(
		&mut self,
		slots: Vec<AggregateSlot>,
		inputs: &[Option<RowExpr>],
		rx: &mut Transaction<'_>,
	) -> Result<(Vec<BoundSlot>, RowLayout), ValueError> {
		let mut bound_slots = Vec::with_capacity(slots.len());
		let mut columns = Vec::with_capacity(slots.len());
		for (index, slot) in slots.into_iter().enumerate() {
			let bound = self.unbound.keep(slot.bind(self.layout, inputs, self.context, rx));
			let output = match &bound {
				Some(bound) => bound.output.clone(),
				None => FieldType::from(ValueType::Any),
			};
			bound_slots.extend(bound);
			columns.push((synthetic_aggregate_column_name(index), output));
		}
		Ok((bound_slots, RowLayout::overlay(columns)?))
	}

	fn bind_outputs(
		&mut self,
		projections: Vec<Projection>,
		keys: &[String],
		slot_layout: &RowLayout,
	) -> Result<(Vec<Output>, RowLayout), ValueError> {
		let groups = GroupColumns {
			keys: NameLookup::new(keys.iter().map(String::as_str)),
			layout: self.layout,
		};
		let mut bound = BoundOutputs::default();
		for projection in projections {
			match projection {
				Projection::Group {
					column,
					alias,
				} => bound.add_group(&alias, groups.resolve(&column)?),
				Projection::Computed {
					alias,
					expression,
				} => {
					let computed = RowExpr::bind(&expression, slot_layout, &self.eval);
					bound.add_computed(&alias, self.unbound.keep(computed))?;
				}
			}
		}
		Ok((bound.outputs, RowLayout::overlay(bound.columns)?))
	}
}

impl BoundOutputs {
	fn add_group(&mut self, alias: &Fragment, group: (usize, FieldType)) {
		let (index, field_type) = group;
		self.columns.push((alias.text().to_string(), field_type));
		self.outputs.push(Output::Group(index));
	}

	fn add_computed(&mut self, alias: &Fragment, computed: Option<RowExpr>) -> Result<(), ValueError> {
		let name = alias.text().to_string();
		let Some(expression) = computed else {
			self.columns.push((name, FieldType::from(ValueType::Any)));
			return Ok(());
		};
		self.columns.push((name, expression.field_type()?));
		self.outputs.push(Output::Computed(expression));
		Ok(())
	}
}

impl GroupColumns<'_> {
	fn resolve(&self, column: &str) -> Result<(usize, FieldType), ValueError> {
		let index = self
			.keys
			.first(column)
			.ok_or_else(|| internal_error!("group column {} is not a key", column))?;
		let field_type = match self.layout.resolve(column) {
			Some(position) => self.layout.columns()[position].field_type.clone(),
			None => FieldType::from(ValueType::Any),
		};
		Ok((index, field_type))
	}
}

fn bind_group_keys(
	keys: &[String],
	projections: &[Projection],
	layout: &RowLayout,
) -> Result<Vec<GroupKey>, ValueError> {
	let found: Vec<Option<usize>> = keys.iter().map(|key| layout.resolve(key)).collect();
	let aliases = projections.iter().filter_map(|projection| match projection {
		Projection::Group {
			alias,
			..
		} => Some(alias),
		Projection::Computed {
			..
		} => None,
	});
	for (index, alias) in found.iter().zip(aliases) {
		if let Some(field_type) = index.map(|index| &layout.columns()[index].field_type)
			&& !field_type.is_optional_any()
			&& !field_type.value_type.is_key_type()
		{
			return Err(error!(operation::aggregate_group_by_unkeyable(
				alias.clone(),
				field_type.value_type.clone()
			)));
		}
	}
	keys.iter()
		.zip(found)
		.map(|(key, index)| {
			let index = index.ok_or_else(|| {
				ValueError::from(CoreError::ResultSetError {
					message: format!("Column '{}' not found", key),
				})
			})?;
			let column = &layout.columns()[index];
			Ok(GroupKey {
				slot: column.slot,
				key_type: column.field_type.value_type.clone(),
			})
		})
		.collect()
}

impl AggregateSlot {
	fn input_column<'l>(
		&self,
		layout: &'l RowLayout,
		column: (&str, &Fragment),
		context: &QueryContext,
		rx: &mut Transaction<'_>,
	) -> Result<&'l LayoutColumn, ValueError> {
		let (name, fragment) = column;
		let function = self.function.info().name.as_str();
		let shown = layout.shown_enum_column(name).and_then(|column| column.field_type.sumtype);
		if let ("math::sum" | "math::avg" | "math::min" | "math::max", Some(id)) = (function, shown) {
			let enum_name = context.services.catalog.enum_name(rx, id)?;
			return Err(enum_is_not_a_number(self.name.clone(), enum_name));
		}
		let index = match function {
			"math::count" => layout.resolve(name),
			_ => layout.position(name),
		};
		let index = index.ok_or_else(|| error!(query::column_not_found(fragment.clone())))?;
		Ok(&layout.columns()[index])
	}

	fn bind(
		self,
		layout: &RowLayout,
		inputs: &[Option<RowExpr>],
		context: &QueryContext,
		rx: &mut Transaction<'_>,
	) -> Result<BoundSlot, ValueError> {
		let (read, input) = match &self.input {
			SlotInput::Column {
				name,
				fragment,
			} => {
				let column = self.input_column(layout, (name, fragment), context, rx)?;
				(SlotRead::Slot(column.slot), column.field_type.clone())
			}
			SlotInput::Expression(index) => {
				let field_type = match &inputs[*index] {
					Some(expression) => expression.field_type()?,
					None => FieldType::from(ValueType::Any),
				};
				(SlotRead::Input(*index), field_type)
			}
		};
		let input_types = [TypeSpec {
			value_type: input.value_type.clone(),
			optional: input.optional,
		}];
		let mut function_context = FunctionContext {
			fragment: self.name.clone(),
			identity: context.identity,
			runtime_context: &context.services.runtime_context,
			statement: &context.statement,
			input_types: &input_types,
		};
		let accumulator =
			self.function.accumulator(&mut function_context, &self.literals)?.ok_or_else(|| {
				ValueError::from(RoutineError::FunctionExecutionFailed {
					function: self.name.clone(),
					reason: format!("Function {} is not an aggregate", self.function.info().name),
				})
			})?;
		let output = self.function.accumulator_output(&self.name, &input, &self.literals)?;
		Ok(BoundSlot {
			read,
			accumulator,
			output,
		})
	}
}

fn drop_unbound(inputs: Vec<Option<RowExpr>>) -> Vec<RowExpr> {
	inputs.into_iter().flatten().collect()
}
