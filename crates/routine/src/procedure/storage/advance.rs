// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_catalog_api::{
	catalog::Catalog,
	completeness::{Advanced, CompletenessWriterRef},
};
use reifydb_model::interface::catalog::{id::object::NamespaceId, object::ObjectId};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::warn;

use crate::procedure::{named_columns, overlay_row};

const NAME: &str = "storage::advance";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("storage::advance"));

pub struct StorageAdvanceProcedure;

impl Default for StorageAdvanceProcedure {
	fn default() -> Self {
		Self::new()
	}
}

impl StorageAdvanceProcedure {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for StorageAdvanceProcedure {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(advance_columns())
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for StorageAdvanceProcedure {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let (objects, at) = match ctx.params {
			Params::Ordinal(args) if args.len() == 2 => (args[0].clone(), args[1].clone()),
			Params::Ordinal(args) => return Err(arity(args.len())),
			_ => return Err(arity(0)),
		};

		if !ctx.identity.is_privileged() {
			return Err(failed(
				"a completeness assertion advances every window reading the object and cannot be \
				 walked back, so it requires a privileged identity",
			));
		}

		let at = match at {
			Value::DateTime(at) => at,
			other => {
				return Err(RoutineError::ProcedureInvalidArgumentType {
					procedure: Fragment::internal(NAME),
					argument_index: 1,
					expected: vec![ValueType::DateTime],
					actual: ArgumentType::of(&other),
				});
			}
		};

		let names = identifiers(&objects)?;
		let resolved = resolve_all(ctx.catalog, ctx.tx, &names)?;

		assert_all(ctx, &resolved, at)?;

		Ok(output(&resolved, at))
	}
}

fn arity(actual: usize) -> RoutineError {
	RoutineError::ProcedureArityMismatch {
		procedure: Fragment::internal(NAME),
		expected: 2,
		actual,
	}
}

fn failed(reason: &str) -> RoutineError {
	RoutineError::ProcedureExecutionFailed {
		procedure: Fragment::internal(NAME),
		reason: reason.to_string(),
	}
}

fn identifiers(objects: &Value) -> Result<Vec<String>, RoutineError> {
	let mut names = Vec::new();
	match objects.unwrap_any() {
		Value::Utf8(name) => names.push(name.clone()),
		Value::List(items, _) => {
			for item in items {
				match item.unwrap_any() {
					Value::Utf8(name) => names.push(name.clone()),
					other => {
						return Err(RoutineError::ProcedureInvalidArgumentType {
							procedure: Fragment::internal(NAME),
							argument_index: 0,
							expected: vec![ValueType::Utf8],
							actual: ArgumentType::of(other),
						});
					}
				}
			}
		}
		other => {
			return Err(RoutineError::ProcedureInvalidArgumentType {
				procedure: Fragment::internal(NAME),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: ArgumentType::of(other),
			});
		}
	}

	if names.is_empty() {
		return Err(failed("no object named; an empty assertion advances nothing and hides the typo"));
	}
	Ok(names)
}

fn resolve_all(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	names: &[String],
) -> Result<Vec<(String, ObjectId)>, RoutineError> {
	let mut resolved: Vec<(String, ObjectId)> = Vec::new();
	let mut seen = Vec::new();

	for name in names {
		let found = resolve_one(catalog, tx, name)?;
		if found.is_empty() {
			return Err(failed(&format!(
				"'{name}' names neither an object nor a namespace; a partially applied assertion \
				 advances some sources and leaves the rest pinned"
			)));
		}
		for (qualified, object) in found {
			if seen.contains(&object) {
				continue;
			}
			seen.push(object);
			resolved.push((qualified, object));
		}
	}

	Ok(resolved)
}

fn resolve_one(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	name: &str,
) -> Result<Vec<(String, ObjectId)>, RoutineError> {
	if let Some((namespace_path, object_name)) = name.rsplit_once("::")
		&& let Some(namespace) = catalog.find_namespace_by_path(&mut tx.reborrow(), namespace_path)?
		&& let Some(object) = find_object(catalog, tx, namespace.id(), object_name)?
	{
		return Ok(vec![(name.to_string(), object)]);
	}

	let Some(namespace) = catalog.find_namespace_by_path(&mut tx.reborrow(), name)? else {
		return Ok(vec![]);
	};
	expand_namespace(catalog, tx, namespace.id(), name)
}

fn find_object(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	namespace: NamespaceId,
	name: &str,
) -> Result<Option<ObjectId>, RoutineError> {
	if let Some(table) = catalog.find_table_by_name(&mut tx.reborrow(), namespace, name)? {
		return Ok(Some(ObjectId::Table(table.id)));
	}
	if let Some(view) = catalog.find_view_by_name(&mut tx.reborrow(), namespace, name)? {
		return Ok(Some(ObjectId::View(view.id())));
	}
	if let Some(ringbuffer) = catalog.find_ringbuffer_by_name(&mut tx.reborrow(), namespace, name)? {
		return Ok(Some(ObjectId::RingBuffer(ringbuffer.id)));
	}
	if let Some(series) = catalog.find_series_by_name(&mut tx.reborrow(), namespace, name)? {
		return Ok(Some(ObjectId::Series(series.id)));
	}
	Ok(None)
}

fn expand_namespace(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	namespace: NamespaceId,
	path: &str,
) -> Result<Vec<(String, ObjectId)>, RoutineError> {
	let mut objects = Vec::new();

	for table in catalog.list_tables(&mut tx.reborrow())? {
		if table.namespace == namespace {
			objects.push((format!("{path}::{}", table.name), ObjectId::Table(table.id)));
		}
	}
	for view in catalog.list_views_all(&mut tx.reborrow())? {
		if view.namespace() == namespace {
			objects.push((format!("{path}::{}", view.name()), ObjectId::View(view.id())));
		}
	}
	for ringbuffer in catalog.list_ringbuffers(&mut tx.reborrow())? {
		if ringbuffer.namespace == namespace {
			objects.push((format!("{path}::{}", ringbuffer.name), ObjectId::RingBuffer(ringbuffer.id)));
		}
	}
	for series in catalog.list_series(&mut tx.reborrow())? {
		if series.namespace == namespace {
			objects.push((format!("{path}::{}", series.name), ObjectId::Series(series.id)));
		}
	}

	Ok(objects)
}

fn assert_all(
	ctx: &mut ProcedureContext<'_, '_>,
	resolved: &[(String, ObjectId)],
	at: DateTime,
) -> Result<(), RoutineError> {
	let writer = ctx.ioc.resolve::<CompletenessWriterRef>().expect("CompletenessWriter not registered in IoC");
	let advances: Vec<(ObjectId, DateTime)> = resolved.iter().map(|&(_, object)| (object, at)).collect();
	for (&(object, _), advanced) in advances.iter().zip(writer.advance(ctx.tx, &advances)?) {
		if let Advanced::Backwards(previous) = advanced {
			warn!(
				object = object.to_u64(),
				previous = %previous,
				at = %at,
				"a completeness assertion went backwards; the recorded instant stands and rows \
				 landing before it fall behind an already sealed window"
			);
		}
	}
	Ok(())
}

fn output(asserted: &[(String, ObjectId)], at: DateTime) -> ProcedureOutput {
	let rows = asserted
		.iter()
		.map(|(name, object)| {
			overlay_row([Value::Utf8(name.clone()), Value::Uint64(object.to_u64()), Value::DateTime(at)])
		})
		.collect();
	ProcedureOutput {
		columns: advance_columns(),
		rows,
	}
}

fn advance_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("object", TypeSpec::bare(ValueType::Utf8)),
		("object_id", TypeSpec::bare(ValueType::Uint64)),
		("complete_through", TypeSpec::bare(ValueType::DateTime)),
	])
}
