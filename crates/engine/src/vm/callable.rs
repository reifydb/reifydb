// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	interface::catalog::policy::{CallableOp, PolicyTargetType},
	internal_error,
	value::rows::{typed_column, typed_rows},
};
use reifydb_evaluate::{stack::SymbolTable, tree::row::overlay_row};
use reifydb_policy::error::PolicyError;
use reifydb_routine_abi::{
	Procedure as RoutineProcedure, context::ProcedureContext, output::ProcedureOutput,
	value_call::assert_declared_columns,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{policy::PolicyEvaluator, vm::services::Services};

pub(crate) enum CallSite<'a> {
	Named,
	EventHandler {
		event: &'a str,
		variant: &'a str,
	},
}

pub(crate) struct ProcedureCall<'a> {
	pub routine: &'a Arc<dyn RoutineProcedure>,
	pub fragment: &'a Fragment,
	pub target: &'a str,
	pub params: &'a Params,
}

pub(crate) fn invoke_procedure_routine(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	tx: &mut Transaction<'_>,
	caller: IdentityId,
	call: ProcedureCall<'_>,
	site: CallSite<'_>,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let session = tx.context().identity.session;
	enforce_call_policy(services, symbols, tx, session, call.target, site)?;

	let mut ctx = ProcedureContext {
		fragment: call.fragment.clone(),
		identity: caller,
		row_count: 1,
		runtime_context: &services.runtime_context,
		tx,
		params: call.params,
		catalog: &services.catalog,
		routines: &services.routines,
		ioc: &services.ioc,
	};
	let output = call.routine.execute(&mut ctx, &[]).map_err(|e| e.with_context(call.fragment.clone(), true))?;
	procedure_rows(call.routine.as_ref(), output)
}

pub(crate) fn procedure_rows(
	procedure: &dyn RoutineProcedure,
	output: ProcedureOutput,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	assert_declared_columns(procedure, &output)?;
	let row_numbers = SystemColumn::RowNumbers.name();
	let mut user = Vec::with_capacity(output.columns.len());
	let mut system = Vec::new();
	for (index, (name, type_spec)) in output.columns.into_iter().enumerate() {
		let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
		let values: Vec<Value> = output.rows.iter().map(|row| row.value(slot)).collect();
		match name == row_numbers {
			true => system.push(procedure_column(
				&procedure.info().name,
				name,
				TypeSpec::bare(SystemColumn::RowNumbers.ty()),
				values,
			)?),
			false => user.push(procedure_column(&procedure.info().name, name, type_spec, values)?),
		}
	}
	user.extend(system);
	typed_rows(user)
}

fn procedure_column(
	procedure: &str,
	name: String,
	type_spec: TypeSpec,
	values: Vec<Value>,
) -> Result<(String, FieldType, Vec<Value>), ValueError> {
	if type_spec.value_type == ValueType::Any && values.iter().all(|value| matches!(value, Value::None { .. })) {
		let values = values.into_iter().map(|_| Value::none()).collect();
		return Ok((name, FieldType::optional_any(), values));
	}
	let (field_type, values) =
		typed_column(Some(type_spec), values, &|| Fragment::internal(&name), |row, declared, found| {
			internal_error!(
				"procedure {} answered a {} in column {} row {}, it declared {}",
				procedure,
				found,
				name,
				row,
				declared
			)
		})?;
	Ok((name, field_type, values))
}

pub(crate) fn number_rows(layout: RowLayout, rows: Vec<Row>) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let row_numbers = SystemColumn::RowNumbers;
	if rows.is_empty() || layout.position(row_numbers.name()).is_some() {
		return Ok((layout, rows));
	}
	let fields = layout
		.columns()
		.iter()
		.map(|column| (column.name.clone(), column.field_type.clone()))
		.chain([(row_numbers.name().to_string(), FieldType::from(row_numbers.ty()))]);
	let numbered = RowLayout::overlay(fields)?;
	let rows = rows
		.into_iter()
		.enumerate()
		.map(|(index, row)| {
			let mut values = layout.values(&row).into_iter().collect::<Vec<_>>();
			values.push(Value::Uint64(index as u64 + 1));
			overlay_row(values)
		})
		.collect();
	Ok((numbered, rows))
}

pub(crate) fn enforce_call_policy(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	tx: &mut Transaction<'_>,
	identity: IdentityId,
	target: &str,
	site: CallSite<'_>,
) -> Result<(), ValueError> {
	let (namespace, object) = match Catalog::split_qualified_name(target) {
		Some((namespace, object)) => (namespace, object.to_string()),
		None => ("default".to_string(), target.to_string()),
	};
	PolicyEvaluator::new(services, symbols)
		.enforce_identity_policy(
			tx,
			identity,
			&namespace,
			&object,
			CallableOp::Call,
			PolicyTargetType::Procedure,
		)
		.map_err(|denial| match site {
			CallSite::Named => denial,
			CallSite::EventHandler {
				event,
				variant,
			} => PolicyError::HandlerCallDenied {
				event: event.to_string(),
				variant: variant.to_string(),
				handler: target.to_string(),
			}
			.into(),
		})
}
