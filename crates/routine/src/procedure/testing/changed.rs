// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	interface::{catalog::object::ObjectId, change::Diff},
	internal_error,
	value::batch::empty_batch,
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		system_columns::{column_view, user_columns},
		value_type::ValueType,
	},
};

use crate::procedure::{named_columns, overlay_row, testing::first_defined_type};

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
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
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
			t.capture_testing_pre_commit()?;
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
			let name = match resolve_object_name(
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
	diff: Diff,
}

fn resolve_object_name(catalog: &Catalog, txn: &mut Transaction<'_>, id: &ObjectId) -> Result<String, ValueError> {
	match id {
		ObjectId::Table(table_id) => {
			let table = catalog
				.find_table(txn, *table_id)?
				.ok_or_else(|| internal_error!("table not found for id {:?}", table_id))?;
			let ns = catalog
				.find_namespace(txn, table.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok(format!("{}::{}", ns.name(), table.name))
		}
		ObjectId::View(view_id) => {
			let view = catalog
				.find_view(txn, *view_id)?
				.ok_or_else(|| internal_error!("view not found for id {:?}", view_id))?;
			let ns = catalog
				.find_namespace(txn, view.namespace())?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok(format!("{}::{}", ns.name(), view.name()))
		}
		ObjectId::RingBuffer(rb_id) => {
			let rb = catalog
				.find_ringbuffer(txn, *rb_id)?
				.ok_or_else(|| internal_error!("ringbuffer not found for id {:?}", rb_id))?;
			let ns = catalog
				.find_namespace(txn, rb.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok(format!("{}::{}", ns.name(), rb.name))
		}
		ObjectId::Series(series_id) => {
			let series = catalog
				.find_series(txn, *series_id)?
				.ok_or_else(|| internal_error!("series not found for id {:?}", series_id))?;
			let ns = catalog
				.find_namespace(txn, series.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok(format!("{}::{}", ns.name(), series.name))
		}
		ObjectId::Dictionary(dict_id) => {
			let dict = catalog
				.find_dictionary(txn, *dict_id)?
				.ok_or_else(|| internal_error!("dictionary not found for id {:?}", dict_id))?;
			let ns = catalog
				.find_namespace(txn, dict.namespace)?
				.ok_or_else(|| internal_error!("namespace not found"))?;
			Ok(format!("{}::{}", ns.name(), dict.name))
		}
		_ => Err(internal_error!("unsupported primitive type {:?}", id)),
	}
}

fn build_output_columns(entries: &[MutationEntry]) -> Result<ProcedureOutput, ValueError> {
	let mut columns = named_columns(&[("op", ValueType::Utf8), ("target", ValueType::Utf8)]);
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
		match &entry.diff {
			Diff::Insert {
				post,
				..
			}
			| Diff::Remove {
				pre: post,
				..
			} => {
				for (field, _) in user_columns(post) {
					let name = field.name().to_string();
					if !field_names.contains(&name) {
						field_names.push(name);
					}
				}
			}
			Diff::Update {
				pre,
				post,
				..
			} => {
				for (field, _) in user_columns(pre) {
					let name = field.name().to_string();
					if !field_names.contains(&name) {
						field_names.push(name);
					}
				}
				for (field, _) in user_columns(post) {
					let name = field.name().to_string();
					if !field_names.contains(&name) {
						field_names.push(name);
					}
				}
			}
		}
	}

	let mut old_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(entries.len()); field_names.len()];
	let mut new_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(entries.len()); field_names.len()];

	for entry in entries {
		let empty = empty_batch();
		let (op, old_cols, new_cols): (&str, &RecordBatch, &RecordBatch) = match &entry.diff {
			Diff::Insert {
				post,
				..
			} => ("insert", &empty, post),
			Diff::Update {
				pre,
				post,
				..
			} => ("update", pre, post),
			Diff::Remove {
				pre,
				..
			} => ("delete", pre, &empty),
		};

		let row_count = match &entry.diff {
			Diff::Insert {
				post,
				..
			} => post.num_rows(),
			Diff::Update {
				post,
				..
			} => post.num_rows(),
			Diff::Remove {
				pre,
				..
			} => pre.num_rows(),
		};

		for row_idx in 0..row_count {
			ops.push(op);
			targets.push(entry.target.as_str());

			for (i, field_name) in field_names.iter().enumerate() {
				let old_val = column_view(old_cols, field_name)?
					.map(|col| col.get_value(row_idx))
					.unwrap_or(Value::none());
				old_columns[i].push(old_val);

				let new_val = column_view(new_cols, field_name)?
					.map(|col| col.get_value(row_idx))
					.unwrap_or(Value::none());
				new_columns[i].push(new_val);
			}
		}
	}

	for (i, name) in field_names.iter().enumerate() {
		columns.push((format!("old_{}", name), first_defined_type(&old_columns[i])));
		columns.push((format!("new_{}", name), first_defined_type(&new_columns[i])));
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
