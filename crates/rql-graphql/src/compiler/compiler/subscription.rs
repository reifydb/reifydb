// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	duration::Duration,
	ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
	system_columns::SystemColumn,
	value_type::ValueType,
};

use crate::{
	collect::{CollectedField, collect_fields},
	compiler::compiler::{
		Budget, CompilerError, Parent, ReadColumns, TYPE_NAME,
		arguments::{ParamList, find_argument, read_arguments, read_count, wrong_value},
		extend, map_step,
		plan::{
			ChangeField, ChangeSource, PlanLimits, Read, SubscriptionField, SubscriptionOptions,
			SubscriptionPlan, SubscriptionSource,
		},
		row_fields, selections_of,
	},
	document::{
		executable::{Field, SelectionSet},
		position::Positioned,
	},
	schema::{
		TypeId,
		types::{FieldEntry, FieldOrigin, ObjectId},
	},
	values::{Runnable, scalar::column_value},
};

pub fn compile_subscription(query: &Runnable<'_>, limits: PlanLimits) -> Result<SubscriptionPlan, CompilerError> {
	let schema = query.schema();
	let root = schema.system().subscription.as_ref().and_then(|name| schema.find(name));
	let root = root.expect("the checks accept only an operation with a type");
	let mut plan = SubscriptionPlan {
		fields: Vec::new(),
		options: SubscriptionOptions::default(),
		reads: Vec::new(),
	};
	let mut budget = Budget {
		limits,
		meta_fields: 0,
	};
	plan.fields = walk_level(query, &mut budget, &mut plan, root, &[&query.operation().selection_set.node], &[])?;
	Ok(plan)
}

fn walk_level(
	query: &Runnable<'_>,
	budget: &mut Budget,
	plan: &mut SubscriptionPlan,
	namespace: TypeId,
	selections: &[&SelectionSet],
	path: &[String],
) -> Result<Vec<SubscriptionField>, CompilerError> {
	let schema = query.schema();
	let mut fields = Vec::new();
	for field in collect_fields(query, namespace, selections) {
		let first = field.fields[0];
		let name = &first.node.name.node.0;
		let entry = schema.field(namespace, name).expect("the checks accept only known fields");
		let path = extend(path, field.key);
		let source = match entry.origin {
			FieldOrigin::None if name == TYPE_NAME => {
				SubscriptionSource::TypeName(schema.entry(namespace).name.clone())
			}
			FieldOrigin::Namespace => {
				let inner = schema.find(&entry.ty.name.0).expect("a namespace has a type");
				let selections = selections_of(&field);
				SubscriptionSource::Namespace(walk_level(
					query,
					budget,
					plan,
					inner,
					&selections,
					&path,
				)?)
			}
			FieldOrigin::Changes(object) => SubscriptionSource::Changes(read_changes(
				query, budget, plan, &field, entry, object, path,
			)?),
			_ => unreachable!("'{name}' is no namespace, table or view"),
		};
		fields.push(SubscriptionField {
			key: field.key.to_string(),
			pos: first.pos,
			source,
		});
	}
	Ok(fields)
}

fn read_changes(
	query: &Runnable<'_>,
	budget: &mut Budget,
	plan: &mut SubscriptionPlan,
	field: &CollectedField<'_>,
	entry: &FieldEntry,
	id: ObjectId,
	path: Vec<String>,
) -> Result<Vec<ChangeField>, CompilerError> {
	let schema = query.schema();
	let object = schema.object(id);
	let first = field.fields[0];
	if budget.limits.reads_max == 0 {
		return Err(CompilerError::TooManyReads {
			max: budget.limits.reads_max,
			pos: first.pos,
		});
	}
	let mut params = ParamList::default();
	let filter = read_arguments(query, first, entry, object, &mut params)?.filter;
	plan.options = options(query, first, entry)?;
	plan.reads.push(Read {
		path: path.clone(),
		pos: first.pos,
		link: None,
		rql: String::new(),
		params: params.into_params(),
		fields: Vec::new(),
		skip: 0,
		first: None,
	});

	let change = schema.find(&entry.ty.name.0).expect("a change has a type");
	let mut columns = ReadColumns::default();
	let mut fields = Vec::new();
	for child in collect_fields(query, change, &selections_of(field)) {
		let first = child.fields[0];
		let name = &first.node.name.node.0;
		let entry = schema.field(change, name).expect("the checks accept only known fields");
		let source = match entry.origin {
			FieldOrigin::None => ChangeSource::TypeName(schema.entry(change).name.clone()),
			FieldOrigin::ChangeOp => ChangeSource::Op,
			FieldOrigin::ChangeId => ChangeSource::Id,
			FieldOrigin::ChangeRow => {
				let parent = Parent {
					index: 0,
					object: id,
					ty: schema.find(&entry.ty.name.0).expect("a table or view has a type"),
					path: &extend(&path, child.key),
					depth: 1,
				};
				let selections = selections_of(&child);
				ChangeSource::Row(row_fields(
					query,
					budget,
					&mut plan.reads,
					&parent,
					&selections,
					&mut columns,
				)?)
			}
			_ => unreachable!("'{name}' is no field of a change"),
		};
		fields.push(ChangeField {
			key: child.key.to_string(),
			pos: first.pos,
			source,
		});
	}

	let mut names = columns.shown;
	names.extend(columns.keys);
	names.push(SystemColumn::RowNumbers.name().to_string());
	let mut steps = vec![format!("from {}", object.rql)];
	steps.extend(filter.map(|filter| format!("filter {{ {filter} }}")));
	steps.push(map_step(names));
	plan.reads[0].rql = steps.join(" | ");
	Ok(fields)
}

fn options(
	query: &Runnable<'_>,
	field: &Positioned<Field>,
	entry: &FieldEntry,
) -> Result<SubscriptionOptions, CompilerError> {
	let count = |name: &str| find_argument(query, field, entry, name).map(|value| read_count(&value)).transpose();
	let wait = |name: &str| -> Result<Option<Duration>, CompilerError> {
		let Some(value) = find_argument(query, field, entry, name) else {
			return Ok(None);
		};
		match column_value(&ValueType::Duration, &value) {
			Some(Value::Duration(duration)) => Ok(Some(duration)),
			_ => Err(wrong_value("a duration", &value)),
		}
	};
	Ok(SubscriptionOptions {
		hydrate: count("hydrate")?.map(HydrateRows::new),
		rows_max: count("maxRows")?.map(RowsMax::new),
		throttle: wait("throttle")?,
		linger: wait("linger")?,
	})
}
