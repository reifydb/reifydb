// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackSumTypeChangeOperations, id::object::NamespaceId, sumtype::SumType,
};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use crate::{
	change::{Change, OperationType, TransactionalSumTypeChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackSumTypeChangeOperations for AdminTransaction {
	fn track_sumtype_created(&mut self, sumtype: SumType) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(sumtype),
			op: OperationType::Create,
		};
		self.changes.add_sumtype_change(change);
		Ok(())
	}

	fn track_sumtype_deleted(&mut self, sumtype: SumType) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(sumtype),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_sumtype_change(change);
		Ok(())
	}
}

impl TransactionalSumTypeChanges for AdminTransaction {
	fn find_sumtype(&self, id: SumTypeId) -> Option<&SumType> {
		for change in self.changes.sumtype.iter().rev() {
			if let Some(def) = &change.post {
				if def.id == id {
					return Some(def);
				}
			} else if let Some(def) = &change.pre
				&& def.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_sumtype_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&SumType> {
		for change in self.changes.sumtype.iter().rev() {
			if let Some(sumtype) = &change.post {
				if sumtype.namespace == namespace && sumtype.name == name {
					return Some(sumtype);
				}
			} else if let Some(sumtype) = &change.pre
				&& sumtype.namespace == namespace
				&& sumtype.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_sumtype_deleted(&self, id: SumTypeId) -> bool {
		self.changes.sumtype.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|d| d.id) == Some(id)
		})
	}

	fn is_sumtype_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.sumtype.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|d| d.namespace == namespace && d.name == name)
					.unwrap_or(false)
		})
	}
}
