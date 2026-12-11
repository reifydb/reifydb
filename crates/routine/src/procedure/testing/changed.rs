// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	interface::{
		catalog::{
			column::{Column, source_layout, view_layout},
			id::object::ViewId,
			object::ObjectId,
		},
		change::Diff,
	},
	internal_error,
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
	value_call::rows_layout,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::procedure::{named_columns, overlay_row, testing::declared_type};

pub struct TestingChanged {
	pub object_type: &'static str,
	info: RoutineInfo,
}

impl TestingChanged {
	pub fn new(object_type: &'static str) -> Self {
		Self {
			object_type,
			info: RoutineInfo::new(&format!("testing::{}::changed", object_type)),
		}
	}
}

impl Procedure for TestingChanged {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for TestingChanged {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let t = match ctx.tx {
			Transaction::Test(t) => t,
			_ => {
				return Err(internal_error!("testing::*::changed() requires a test transaction").into());
			}
		};

		let filter_arg = extract_optional_string_param(ctx.params);

		if self.object_type == "views" {
			let views: BTreeSet<ViewId> = t
				.accumulator_entries_from()
				.iter()
				.filter_map(|(id, _)| match id {
					ObjectId::View(view) => Some(*view),
					_ => None,
				})
				.collect();
			let mut layouts: BTreeMap<ObjectId, RowLayout> = BTreeMap::new();
			for view in views {
				let found =
					ctx.catalog.find_view(&mut Transaction::Test(Box::new(t.reborrow())), view)?;
				if let Some(found) = found {
					layouts.insert(ObjectId::View(view), view_layout(&found)?);
				}
			}
			t.capture_testing_pre_commit(&layouts)?;
		}

		let entries: Vec<_> =
			t.accumulator_entries_from().iter().map(|(id, diff)| (*id, diff.clone())).collect();

		let mut mutations: Vec<MutationEntry> = Vec::new();

		for (object_id, diff) in &entries {
			let type_matches = matches!(
				(&object_id, self.object_type),
				(ObjectId::Table(_), "tables")
					| (ObjectId::View(_), "views") | (ObjectId::RingBuffer(_), "ringbuffers")
					| (ObjectId::Series(_), "series") | (ObjectId::Dictionary(_), "dictionaries")
			);
			if !type_matches {
				continue;
			}

			let catalog: &Catalog = ctx.catalog;
			let (name, layout) = match resolve_object(
				catalog,
				&mut Transaction::Test(Box::new(t.reborrow())),
				object_id,
			) {
				Ok(n) => n,
				Err(_) => continue,
			};

			if let Some(filter) = filter_arg.as_deref()
				&& name != filter
			{
				continue;
			}

			mutations.push(MutationEntry {
				target: name,
				layout,
				diff: diff.clone(),
			});
		}

		mutations.sort_by(|a, b| a.target.cmp(&b.target));
		Ok(build_output_columns(&mutations)?)
	}
}

fn extract_optional_string_param(params: &Params) -> Option<String> {
	match params {
		Params::Ordinal(args) if !args.is_empty() => match &args[0] {
			Value::Utf8(s) => Some(s.clone()),
			_ => None,
		},
		_ => None,
	}
}

struct MutationEntry {
	target: String,
	layout: RowLayout,
	diff: Diff,
}

fn resolve_object(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	id: &ObjectId,
) -> Result<(String, RowLayout), ValueError> {
	match id {
		ObjectId::Table(table_id) => {
			let table = catalog
				.find_table(txn, *table_id)?
				.ok_or_else(|| internal_error!("table not found for id {:?}", table_id))?;
			let ns = catalog
				.find_namespace(txn, table.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok((format!("{}::{}", ns.name(), table.name), source_layout(None, &table.columns, &[])?))
		}
		ObjectId::View(view_id) => {
			let view = catalog
				.find_view(txn, *view_id)?
				.ok_or_else(|| internal_error!("view not found for id {:?}", view_id))?;
			let ns = catalog
				.find_namespace(txn, view.namespace())?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok((format!("{}::{}", ns.name(), view.name()), source_layout(None, view.columns(), &[])?))
		}
		ObjectId::RingBuffer(rb_id) => {
			let rb = catalog
				.find_ringbuffer(txn, *rb_id)?
				.ok_or_else(|| internal_error!("ringbuffer not found for id {:?}", rb_id))?;
			let ns = catalog
				.find_namespace(txn, rb.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok((format!("{}::{}", ns.name(), rb.name), source_layout(None, &rb.columns, &[])?))
		}
		ObjectId::Series(series_id) => {
			let series = catalog
				.find_series(txn, *series_id)?
				.ok_or_else(|| internal_error!("series not found for id {:?}", series_id))?;
			let ns = catalog
				.find_namespace(txn, series.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			let data: Vec<Column> = series.data_columns().cloned().collect();
			let layout = source_layout(Some(series.key_field()), &data, &[])?;
			Ok((format!("{}::{}", ns.name(), series.name), layout))
		}
		ObjectId::Dictionary(dict_id) => {
			let dict = catalog
				.find_dictionary(txn, *dict_id)?
				.ok_or_else(|| internal_error!("dictionary not found for id {:?}", dict_id))?;
			let ns = catalog
				.find_namespace(txn, dict.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			let layout = RowLayout::overlay([(
				"value".to_string(),
				FieldType {
					value_type: dict.value_type.clone(),
					optional: false,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
				},
			)])?;
			Ok((format!("{}::{}", ns.name(), dict.name), layout))
		}
		_ => Err(internal_error!("unsupported primitive type {:?}", id)),
	}
}

fn build_output_columns(entries: &[MutationEntry]) -> Result<ProcedureOutput, ValueError> {
	let mut columns =
		named_columns(&[("op", TypeSpec::bare(ValueType::Utf8)), ("target", TypeSpec::bare(ValueType::Utf8))]);
	if entries.is_empty() {
		return Ok(ProcedureOutput {
			columns,
			rows: Vec::new(),
		});
	}

	let mut ops: Vec<&str> = Vec::new();
	let mut targets: Vec<&str> = Vec::new();

	let mut field_names: Vec<String> = Vec::new();
	for entry in entries {
		for column in entry.layout.user_columns() {
			if !field_names.contains(&column.name) {
				field_names.push(column.name.clone());
			}
		}
	}

	let types = field_names
		.iter()
		.map(|name| declared_type(entries.iter().map(|entry| &entry.layout), name))
		.collect::<Result<Vec<_>, ValueError>>()?;

	let mut old_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(entries.len()); field_names.len()];
	let mut new_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(entries.len()); field_names.len()];

	for entry in entries {
		let none: &[Row] = &[];
		let (op, old_rows, new_rows): (&str, &[Row], &[Row]) = match &entry.diff {
			Diff::Insert {
				post,
				..
			} => ("insert", none, post),
			Diff::Update {
				pre,
				post,
				..
			} => ("update", pre, post),
			Diff::Remove {
				pre,
				..
			} => ("delete", pre, none),
		};
		let old_layout = rows_layout(&entry.layout, old_rows)?;
		let new_layout = rows_layout(&entry.layout, new_rows)?;
		let row_count = old_rows.len().max(new_rows.len());

		for row_idx in 0..row_count {
			ops.push(op);
			targets.push(entry.target.as_str());

			for (i, field_name) in field_names.iter().enumerate() {
				old_columns[i].push(row_value(&old_layout, old_rows, row_idx, field_name, &types[i]));
				new_columns[i].push(row_value(&new_layout, new_rows, row_idx, field_name, &types[i]));
			}
		}
	}

	for (i, name) in field_names.iter().enumerate() {
		columns.push((format!("old_{}", name), TypeSpec::optional(types[i].clone())));
		columns.push((format!("new_{}", name), TypeSpec::optional(types[i].clone())));
	}

	let rows =
		ops.iter()
			.zip(&targets)
			.enumerate()
			.map(|(index, (op, target))| {
				overlay_row(
					[Value::Utf8(op.to_string()), Value::Utf8(target.to_string())]
						.into_iter()
						.chain(old_columns.iter().zip(&new_columns).flat_map(|(old, new)| {
							[old[index].clone(), new[index].clone()]
						})),
				)
			})
			.collect();

	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

fn row_value(layout: &RowLayout, rows: &[Row], index: usize, name: &str, declared: &ValueType) -> Value {
	match (rows.get(index), layout.columns().iter().find(|column| column.name == name)) {
		(Some(row), Some(column)) => row.value(column.slot),
		_ => Value::none_of(declared.clone()),
	}
}

#[cfg(test)]
mod tests {
	use reifydb_core::interface::change::Diff;
	use reifydb_testing_flow::rows::{layout_of, rows_of};
	use reifydb_value::value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	};

	use super::{MutationEntry, build_output_columns};

	#[test]
	fn a_delete_types_its_new_columns_from_the_layout_not_from_its_none_cells() {
		// A delete has no new row; typing new_ from its values gives Any, so no compare binds.
		let layout = layout_of(&[("id", TypeSpec::bare(ValueType::Int32))]);
		let pre = rows_of(&layout, vec![vec![("id", Value::Int32(1))]]);
		let entry = MutationEntry {
			target: "test::t".to_string(),
			layout,
			diff: Diff::remove(pre),
		};

		let output = build_output_columns(&[entry]).unwrap();

		let typed = |name: &str| {
			output.columns.iter().find(|(column, _)| column == name).map(|(_, spec)| spec.clone())
		};
		assert_eq!(typed("old_id"), Some(TypeSpec::optional(ValueType::Int32)));
		assert_eq!(typed("new_id"), Some(TypeSpec::optional(ValueType::Int32)));
	}
}
