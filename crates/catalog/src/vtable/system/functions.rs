// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::arg_count::ArgCount, value_type::ValueType},
};

use crate::{
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionRow {
	pub name: String,
	pub namespace: Option<String>,
	pub kind: &'static str,
	pub args_min: ArgCount,
	pub args_max: Option<ArgCount>,
	pub description: Option<String>,
	pub alias_of: Option<String>,
}

pub struct SystemFunctions {
	pub(crate) vtable: Arc<VTable>,
	rows: Vec<FunctionRow>,
	exhausted: bool,
}

impl SystemFunctions {
	pub fn new(rows: Vec<FunctionRow>) -> Self {
		Self {
			vtable: SystemCatalog::get_system_functions_table().clone(),
			rows,
			exhausted: false,
		}
	}
}

fn optional_utf8(value: &Option<String>) -> Value {
	match value {
		Some(v) => Value::Utf8(v.clone()),
		None => Value::none_of(ValueType::Utf8),
	}
}

impl BaseVTable for SystemFunctions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = self
			.rows
			.iter()
			.map(|row| {
				vec![
					Value::utf8(row.name.as_str()),
					optional_utf8(&row.namespace),
					Value::utf8(row.kind),
					Value::uint64(row.args_min.count() as u64),
					match row.args_max {
						Some(n) => Value::Uint64(n.count() as u64),
						None => Value::none_of(ValueType::Uint64),
					},
					optional_utf8(&row.description),
					optional_utf8(&row.alias_of),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["name", "namespace", "kind", "min_args", "max_args", "description", "alias_of"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
