// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackSumTypeChangeOperations, id::object::NamespaceId, sumtype::SumType,
};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use crate::{
	change::{
		TransactionalSumTypeChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
		self.changes.sumtype.find_latest(|sumtype| sumtype.id, id)
	}

	fn find_sumtype_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&SumType> {
		self.changes
			.sumtype
			.find_latest(|sumtype| (sumtype.namespace, sumtype.name.as_str()), (namespace, name))
	}

	fn is_sumtype_deleted(&self, id: SumTypeId) -> bool {
		self.changes.sumtype.is_gone(|sumtype| sumtype.id, id)
	}

	fn is_sumtype_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.sumtype.is_gone(|sumtype| (sumtype.namespace, sumtype.name.as_str()), (namespace, name))
	}
}
