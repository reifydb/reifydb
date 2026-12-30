// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{
	procedure::{Procedure, RqlTrigger},
	vtable::VTable,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use serde_json::to_string;

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemProcedureRql {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemProcedureRql {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemProcedureRql {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_rql_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedureRql {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let procs: Vec<_> = CatalogStore::list_procedures_all(txn)?
			.into_iter()
			.filter(|p| matches!(p, Procedure::Rql { .. }))
			.collect();

		let mut rows = Vec::new();
		for p in procs {
			let Procedure::Rql {
				id,
				namespace,
				name,
				return_type,
				body,
				trigger,
				run_as,
				..
			} = p
			else {
				continue;
			};
			let return_type = match return_type {
				Some(rt) => Value::Utf8(to_string(&rt).expect("TypeConstraint serializes")),
				None => Value::none_of(ValueType::Utf8),
			};
			let (trigger_kind, event_sumtype, event_index) = match trigger {
				RqlTrigger::Call => {
					("call", Value::none_of(ValueType::Uint64), Value::none_of(ValueType::Uint16))
				}
				RqlTrigger::Event {
					variant,
				} => (
					"event",
					Value::Uint64(variant.sumtype_id.0),
					Value::Uint16(variant.variant_tag as u16),
				),
			};
			rows.push(vec![
				Value::uint64(*id),
				Value::uint64(namespace.0),
				Value::utf8(name),
				return_type,
				Value::utf8(body),
				Value::utf8(trigger_kind),
				event_sumtype,
				event_index,
				Value::utf8(run_as.as_str()),
			]);
		}

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"namespace_id",
				"name",
				"return_type",
				"body",
				"trigger_kind",
				"event_sumtype_id",
				"event_variant_index",
				"run_as",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
