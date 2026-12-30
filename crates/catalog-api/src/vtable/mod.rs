// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod operator_library;
pub mod user;

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, vtable::VTable},
	internal_error,
	sort::SortKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	reifydb_assertions,
	value::{
		Value,
		constraint::{Constraint, arg_count::ArgCount},
		value_type::field::FieldType,
	},
};

use crate::vtable::operator_library::OperatorLibrary;

#[derive(Debug)]
pub struct Batch {
	pub layout: Arc<RowLayout>,
	pub rows: Vec<Row>,
}

impl Batch {
	pub fn new(vtable: &VTable, names: &[&str], rows: Vec<Vec<Value>>) -> Result<Self, ValueError> {
		let columns = names
			.iter()
			.map(|name| {
				let column =
					vtable.columns.iter().find(|column| column.name == *name).ok_or_else(|| {
						internal_error!("virtual table {} has no column {}", vtable.name, name)
					})?;
				let sumtype = match column.constraint.constraint() {
					Some(Constraint::SumType(id)) => Some(*id),
					_ => None,
				};
				Ok((
					column.name.clone(),
					FieldType {
						value_type: column.constraint.get_type(),
						optional: column.constraint.is_optional(),
						bytes_max: None,
						dictionary_id: None,
						sumtype,
						none_only: false,
					},
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let rows = rows
			.into_iter()
			.map(|values| {
				Ok(Row::new(
					Default::default(),
					values.into_iter()
						.enumerate()
						.map(|(index, value)| match columns.get(index) {
							Some((_, field_type)) => value.adopt(&field_type.value_type),
							None => Ok(value),
						})
						.collect::<Result<_, ValueError>>()?,
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let layout = RowLayout::overlay(columns)?;
		reifydb_assertions! {
			layout.assert_rows(&rows);
		}
		Ok(Self {
			layout: Arc::new(layout),
			rows,
		})
	}

	pub fn from_parts(layout: RowLayout, rows: Vec<Row>) -> Self {
		Self {
			layout: Arc::new(layout),
			rows,
		}
	}
}

pub enum VTableContext {
	Basic {
		params: Params,
	},

	PushDown {
		order_by: Vec<SortKey>,

		limit: Option<usize>,

		params: Params,
	},
}

pub trait BaseVTable: Send + Sync {
	fn initialize(&mut self, txn: &mut Transaction<'_>, ctx: VTableContext) -> Result<(), ValueError>;

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError>;

	fn vtable(&self) -> &VTable;
}

pub type UserVTableDataFunction = Arc<dyn Fn(&Params) -> (RowLayout, Vec<Row>) + Send + Sync>;

pub struct UserDefinedVTable {
	vtable: Arc<VTable>,
	data_fn: UserVTableDataFunction,
	params: Option<Params>,
	exhausted: bool,
}

impl UserDefinedVTable {
	pub fn new(vtable: Arc<VTable>, data_fn: UserVTableDataFunction) -> Self {
		Self {
			vtable,
			data_fn,
			params: None,
			exhausted: false,
		}
	}
}

impl BaseVTable for UserDefinedVTable {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, ctx: VTableContext) -> Result<(), ValueError> {
		self.params = Some(match ctx {
			VTableContext::Basic {
				params,
			} => params,
			VTableContext::PushDown {
				params,
				..
			} => params,
		});
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let params_default = Params::default();
		let params_ref = self.params.as_ref().unwrap_or(&params_default);
		let (layout, rows) = (self.data_fn)(params_ref);

		self.exhausted = true;
		Ok(Some(Batch::from_parts(layout, rows)))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratorRow {
	pub name: String,
	pub namespace: Option<String>,
	pub args_min: ArgCount,
	pub args_max: Option<ArgCount>,
	pub description: Option<String>,
}

pub struct SystemVTableContext<'a> {
	pub ioc: &'a IocContainer,
	pub operators: &'a OperatorLibrary,
	pub functions: &'a dyn Fn() -> Vec<FunctionRow>,
	pub generators: &'a dyn Fn() -> Vec<GeneratorRow>,
}

pub trait SystemVTableFactory {
	fn create_system_vtable(
		&self,
		namespace: NamespaceId,
		name: &str,
		context: &SystemVTableContext<'_>,
	) -> Option<Box<dyn BaseVTable>>;
}
