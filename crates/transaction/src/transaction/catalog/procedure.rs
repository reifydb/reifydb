// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackProcedureChangeOperations,
	id::{object::NamespaceId, routine::ProcedureId},
	procedure::Procedure,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalProcedureChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackProcedureChangeOperations for AdminTransaction {
	fn track_procedure_created(&mut self, procedure: Procedure) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(procedure),
			op: OperationType::Create,
		};
		self.changes.add_procedure_change(change);
		Ok(())
	}

	fn track_procedure_deleted(&mut self, procedure: Procedure) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(procedure),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_procedure_change(change);
		Ok(())
	}
}

impl TransactionalProcedureChanges for AdminTransaction {
	fn find_procedure_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Procedure> {
		self.changes
			.procedure
			.find_latest(|procedure| (procedure.namespace(), procedure.name()), (namespace, name))
	}

	fn is_procedure_deleted(&self, id: ProcedureId) -> bool {
		self.changes.procedure.is_gone(Procedure::id, id)
	}

	fn is_procedure_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.procedure.is_gone(|procedure| (procedure.namespace(), procedure.name()), (namespace, name))
	}
}
