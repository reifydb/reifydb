// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackRoleChangeOperations,
	identity::{Role, RoleId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalRoleChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::role::{RolePostCreateContext, RolePreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackRoleChangeOperations for AdminTransaction {
	fn track_role_created(&mut self, role: Role) -> Result<(), ValueError> {
		self.interceptors.role_post_create.execute(RolePostCreateContext::new(&role))?;
		let change = Change {
			pre: None,
			post: Some(role),
			op: OperationType::Create,
		};
		self.changes.add_role_change(change);
		Ok(())
	}

	fn track_role_deleted(&mut self, role: Role) -> Result<(), ValueError> {
		self.interceptors.role_pre_delete.execute(RolePreDeleteContext::new(&role))?;
		let change = Change {
			pre: Some(role),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_role_change(change);
		Ok(())
	}
}

impl TransactionalRoleChanges for AdminTransaction {
	fn find_role(&self, id: RoleId) -> Option<&Role> {
		self.changes.role.find_latest(|role| role.id, id)
	}

	fn find_role_by_name(&self, name: &str) -> Option<&Role> {
		self.changes.role.find_latest(|role| role.name.as_str(), name)
	}

	fn is_role_deleted(&self, id: RoleId) -> bool {
		self.changes.role.is_gone(|role| role.id, id)
	}

	fn is_role_deleted_by_name(&self, name: &str) -> bool {
		self.changes.role.is_gone(|role| role.name.as_str(), name)
	}
}
