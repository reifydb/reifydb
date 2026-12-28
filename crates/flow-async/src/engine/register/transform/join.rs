// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, shape::RowFamily};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::{
		check_expressions, layout_context,
		source::{catalog_layout, decoded_layout, mark_layout, sumtype_tags},
	},
	pick::BoundPick,
	time_domain::JoinTime,
};
use reifydb_model::{
	common::JoinType,
	error::diagnostic::{
		operation::{join_key_type_mismatch, lookup_key_type_mismatch, lookup_right_unsupported},
		query::column_not_found,
	},
	flow::operator::LookupObject,
	interface::catalog::{
		column::Column,
		config::{ConfigKey, GetConfig},
		flow::{FlowId, OperatorId},
		object::ObjectId,
		partition::PartitionColumn,
		storage::StorageId,
		view::{View, ViewKind},
	},
	operator_with::{Emit, JoinWith, LookupWith},
	row::row_shape_from_columns,
};
use reifydb_rql_evaluate::expression::context::EvalContext;
use reifydb_rql_expression::{
	Expression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{sumtype::SumTypeId, value_type::ValueType},
};

use crate::{
	engine::FlowEngineInner,
	operator::{
		join::{
			kept::{entry_layout, kept_dictionary_columns},
			operator::{JoinOperator, JoinSideConfig},
		},
		lookup::operator::{LookupConfig, LookupOperator},
	},
};

impl FlowEngineInner {
	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_join(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		join_type: JoinType,
		left: Vec<Expression>,
		right: Vec<Expression>,
		alias: Option<String>,
		natural: bool,
		with: JoinWith,
		time: JoinTime,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		if inputs.len() != 2 {
			return Err(ValueError::from(FlowGraphError::NodeInputArity {
				operator: "Join",
				expected: "exactly 2",
				found: inputs.len(),
			}));
		}

		let left_node = inputs[0];
		let right_node = inputs[1];

		let left_layout = self
			.operators
			.get(&(flow_id, left_node))
			.ok_or_else(|| {
				ValueError::from(FlowGraphError::ParentOperatorNotFound {
					input: "left parent".to_string(),
				})
			})?
			.output_layout()?;
		let left_system = left_layout.as_ref().map(RowLayout::system_columns).unwrap_or_default();
		let left_input = left_layout.clone();
		let left_user_layout = left_layout.map(|layout| layout.user_layout()).transpose()?.unwrap_or_default();
		let left_decoded = decoded_layout(&left_user_layout, |id| self.catalog.find_dictionary(txn, id))?;

		let right_input = self
			.operators
			.get(&(flow_id, right_node))
			.ok_or_else(|| {
				ValueError::from(FlowGraphError::ParentOperatorNotFound {
					input: "right parent".to_string(),
				})
			})?
			.output_layout()?;
		let right_user_layout = right_input
			.as_ref()
			.map(RowLayout::user_layout)
			.expect("right side of join must have a statically known layout")?;
		let right_decoded = decoded_layout(&right_user_layout, |id| self.catalog.find_dictionary(txn, id))?;

		let (left_exprs, right_exprs) = if natural {
			let common = common_column_names(&left_user_layout, &right_user_layout);
			let keys: Vec<Expression> = common.iter().map(|name| natural_key_expr(name)).collect();
			(keys.clone(), keys)
		} else {
			(left, right)
		};
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_key_names(Some(&right_decoded), &right_exprs, &typing_ctx)?;
		check_key_names(left_input.as_ref().map(|_| &left_decoded), &left_exprs, &typing_ctx)?;
		if let (Some(pick), Some(right)) = (&with.pick, &right_input) {
			BoundPick::bind(right, pick, alias.as_deref().unwrap_or("the right side"))?;
		}
		ensure_join_key_types(&left_exprs, &right_exprs, &left_decoded, &right_decoded, natural, |id| {
			self.catalog.enum_name(&mut txn.reborrow(), id)
		})?;
		let (left_kept, right_kept) = kept_dictionary_columns(
			&left_user_layout,
			&right_user_layout,
			&left_exprs,
			&right_exprs,
			with.pick.as_ref(),
		)?;
		let left_user_layout = entry_layout(&left_user_layout, &left_decoded, &left_kept)?;
		let right_user_layout = entry_layout(&right_user_layout, &right_decoded, &right_kept)?;

		let (forget_left, forget_right) = (with.forget_left(), with.forget_right());
		let (drop_left, drop_right) = (with.effective_drop_left(), with.effective_drop_right());

		self.operators.insert(
			(flow_id, operator_id),
			Box::new(
				JoinOperator::new(
					JoinSideConfig {
						layout: left_user_layout,
						operator: left_node,
						exprs: left_exprs,
					},
					JoinSideConfig {
						layout: right_user_layout,
						operator: right_node,
						exprs: right_exprs,
					},
					operator_id,
					join_type,
					alias,
					self.routines.clone(),
					self.runtime_context.clone(),
					with.emit,
					natural,
					with.pick,
					forget_left,
					forget_right,
					time,
					Arc::clone(ctx),
				)?
				.with_drop(drop_left, drop_right)
				.with_left_system(left_system)
				.with_input_layouts(left_input, right_input),
			),
		);
		Ok(())
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_lookup(
		&mut self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		join_type: JoinType,
		right: LookupObject,
		left: Vec<Expression>,
		alias: Option<String>,
		with: LookupWith,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let expected = match with.emit {
			Emit::On | Emit::After(_) => 2,
			Emit::Off => 1,
		};
		if inputs.len() != expected {
			return Err(ValueError::from(FlowGraphError::NodeInputArity {
				operator: "Lookup",
				expected: match with.emit {
					Emit::On | Emit::After(_) => "exactly 2",
					Emit::Off => "exactly 1",
				},
				found: inputs.len(),
			}));
		}

		let left_node = inputs[0];
		let right_node = inputs.get(1).copied();
		let left_layout = self
			.operators
			.get(&(flow_id, left_node))
			.ok_or_else(|| {
				ValueError::from(FlowGraphError::ParentOperatorNotFound {
					input: "left parent".to_string(),
				})
			})?
			.output_layout()?;
		let left_system = left_layout.as_ref().map(RowLayout::system_columns).unwrap_or_default();
		let left_input = left_layout.clone();
		let left_user_layout = left_layout.map(|layout| layout.user_layout()).transpose()?.unwrap_or_default();
		let left_decoded = decoded_layout(&left_user_layout, |id| self.catalog.find_dictionary(txn, id))?;

		let right_input = match right_node {
			Some(node) => self
				.operators
				.get(&(flow_id, node))
				.ok_or_else(|| {
					ValueError::from(FlowGraphError::ParentOperatorNotFound {
						input: "right parent".to_string(),
					})
				})?
				.output_layout()?,
			None => None,
		};

		let (storage, family, deferred, columns, partition_by) = match right {
			LookupObject::Table(table) => {
				let table = self.catalog.get_table(&mut txn.reborrow(), table)?;
				(StorageId::Table(table.id), RowFamily::Table, false, table.columns, table.partition_by)
			}
			LookupObject::RingBuffer(ringbuffer) => {
				let ringbuffer = self.catalog.get_ringbuffer(&mut txn.reborrow(), ringbuffer)?;
				(
					StorageId::RingBuffer(ringbuffer.id),
					RowFamily::RingBuffer,
					false,
					ringbuffer.columns,
					ringbuffer.partition_by,
				)
			}
			LookupObject::View(view) => match self.catalog.get_view(&mut txn.reborrow(), view)? {
				View::Table(view) if view.sort.is_empty() => (
					StorageId::View(view.id),
					RowFamily::Table,
					view.kind == ViewKind::Deferred,
					view.columns,
					view.partition_by,
				),
				other => {
					return Err(error!(lookup_right_unsupported(Fragment::None, other.name())));
				}
			},
		};

		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let typing_ctx = layout_context(&self.routines, &self.runtime_context, ctx, &statement);
		check_key_names(left_input.as_ref().map(|_| &left_decoded), &left, &typing_ctx)?;
		ensure_lookup_key_types(&left, &left_decoded, &columns, &partition_by)?;

		let shape = row_shape_from_columns(family, &columns);
		let right_tags = sumtype_tags(&columns);
		let right_stored = catalog_layout(&columns)?;
		let right_keys: Vec<Expression> =
			partition_by.iter().map(|declared| natural_key_expr(&declared.name)).collect();
		let (left_kept, right_kept) =
			kept_dictionary_columns(&left_user_layout, &right_stored, &left, &right_keys, None)?;
		let left_user_layout = entry_layout(&left_user_layout, &left_decoded, &left_kept)?;
		let right_decoded = decoded_layout(&right_stored, |id| self.catalog.find_dictionary(txn, id))?;
		let right_user_layout =
			mark_layout(&entry_layout(&right_stored, &right_decoded, &right_kept)?, &right_tags)?;
		let right_kept = right_kept.into_iter().collect();
		let left_drop = with.effective_drop();
		let left_forget = with.forget;

		let operator = LookupOperator::new(LookupConfig {
			operator: operator_id,
			left_node,
			right_node,
			right_kept,
			emit_after: match with.emit {
				Emit::After(delay) => Some(delay),
				Emit::On | Emit::Off => None,
			},
			exact: with.exact,
			join_type,
			right,
			deferred,
			storage,
			columns,
			partition_by,
			shape,
			left,
			left_user_layout,
			right_user_layout,
			alias,
			left_drop,
			left_forget,
			routines: self.routines.clone(),
			runtime_context: self.runtime_context.clone(),
			ctx: Arc::clone(ctx),
			writes: self.substrate.writes.register(storage),
			cache_entries: self.catalog.get_config_uint64(ConfigKey::FlowLookupCacheEntries) as usize,
		})?
		.with_left_system(left_system)
		.with_input_layouts(left_input, right_input);
		self.operators.insert((flow_id, operator_id), Box::new(operator));
		if let (LookupObject::View(view), true) = (right, deferred) {
			self.add_lookup_source(flow_id, operator_id, ObjectId::view(view));
		}
		Ok(())
	}
}

fn check_key_names(layout: Option<&RowLayout>, keys: &[Expression], ctx: &EvalContext) -> Result<(), ValueError> {
	let Some(layout) = layout else {
		return Ok(());
	};
	for key in keys {
		match key {
			Expression::AccessSource(access) => {
				if layout.resolve(access.column.name.text()).is_none() {
					return Err(error!(column_not_found(key.full_fragment_owned())));
				}
			}
			_ => check_expressions(Some(layout), from_ref(key), ctx)?,
		}
	}
	Ok(())
}

fn ensure_lookup_key_types(
	left: &[Expression],
	left_layout: &RowLayout,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Result<(), ValueError> {
	for (key, declared) in left.iter().zip(partition_by) {
		let Some(right_column) = columns.iter().find(|column| column.name == declared.name) else {
			continue;
		};
		let Some(left_type) = key_type(key, left_layout) else {
			continue;
		};
		let right_type = right_column.constraint.get_type();
		if !lookup_key_types_compatible(&left_type, &right_type) {
			return Err(error!(lookup_key_type_mismatch(key.full_fragment_owned(), left_type, right_type)));
		}
	}
	Ok(())
}

fn ensure_join_key_types(
	left: &[Expression],
	right: &[Expression],
	left_layout: &RowLayout,
	right_layout: &RowLayout,
	natural: bool,
	mut enum_name: impl FnMut(SumTypeId) -> Result<String, ValueError>,
) -> Result<(), ValueError> {
	for (left_key, right_key) in left.iter().zip(right) {
		if let (Some(left_enum), Some(right_enum)) =
			(key_enum(left_key, left_layout, natural), key_enum(right_key, right_layout, natural))
			&& left_enum != right_enum
		{
			return Err(error!(join_key_type_mismatch(
				left_key.full_fragment_owned(),
				ValueType::enum_named(enum_name(left_enum)?),
				ValueType::enum_named(enum_name(right_enum)?)
			)));
		}
		let (Some(left_type), Some(right_type)) =
			(key_type(left_key, left_layout), key_type(right_key, right_layout))
		else {
			continue;
		};
		if left_type != right_type {
			return Err(error!(join_key_type_mismatch(
				left_key.full_fragment_owned(),
				left_type,
				right_type
			)));
		}
	}
	Ok(())
}

fn key_name(key: &Expression) -> Option<&str> {
	match key {
		Expression::Column(ColumnExpression(column)) => Some(column.name.text()),
		Expression::AccessSource(access) => Some(access.column.name.text()),
		_ => None,
	}
}

fn key_enum(key: &Expression, layout: &RowLayout, natural: bool) -> Option<SumTypeId> {
	let name = key_name(key)?;
	let index = match natural {
		true => layout.position(name),
		false => layout.enum_position(name),
	};
	layout.columns()[index?].field_type.sumtype
}

fn key_type(key: &Expression, layout: &RowLayout) -> Option<ValueType> {
	let field_type = &layout.columns()[layout.resolve(key_name(key)?)?].field_type;
	match (&field_type.value_type, field_type.optional) {
		(ValueType::Any, true) => None,
		(value_type, _) => Some(value_type.clone()),
	}
}

fn lookup_key_types_compatible(left: &ValueType, right: &ValueType) -> bool {
	left == right || (left.is_number() && right.is_number())
}

fn common_column_names(left: &RowLayout, right: &RowLayout) -> Vec<String> {
	let right_names: Vec<String> = right.columns().iter().map(|column| column.name.clone()).collect();
	left.columns().iter().map(|column| column.name.clone()).filter(|name| right_names.contains(name)).collect()
}

fn natural_key_expr(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: Fragment::internal("_context"),
			name: Fragment::internal("_context"),
		},
		name: Fragment::internal(name),
	}))
}
