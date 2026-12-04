// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackProcedureChangeOperations,
	id::{object::NamespaceId, routine::ProcedureId},
	procedure::Procedure,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalProcedureChanges},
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
	fn find_procedure(&self, id: ProcedureId) -> Option<&Procedure> {
		for change in self.changes.procedure.iter().rev() {
			if let Some(procedure) = &change.post {
				if procedure.id() == id {
					return Some(procedure);
				}
			} else if let Some(procedure) = &change.pre
				&& procedure.id() == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_procedure_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Procedure> {
		for change in self.changes.procedure.iter().rev() {
			if let Some(procedure) = &change.post {
				if procedure.namespace() == namespace && procedure.name() == name {
					return Some(procedure);
				}
			} else if let Some(procedure) = &change.pre
				&& procedure.namespace() == namespace
				&& procedure.name() == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_procedure_deleted(&self, id: ProcedureId) -> bool {
		self.changes.procedure.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|p| p.id()) == Some(id)
		})
	}

	fn is_procedure_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.procedure.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|p| p.namespace() == namespace && p.name() == name)
					.unwrap_or(false)
		})
	}
}
