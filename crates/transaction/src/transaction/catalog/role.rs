// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackRoleChangeOperations,
	identity::{Role, RoleId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalRoleChanges},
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
		for change in self.changes.role.iter().rev() {
			if let Some(role) = &change.post {
				if role.id == id {
					return Some(role);
				}
			} else if let Some(role) = &change.pre
				&& role.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_role_by_name(&self, name: &str) -> Option<&Role> {
		for change in self.changes.role.iter().rev() {
			if let Some(role) = &change.post {
				if role.name == name {
					return Some(role);
				}
			} else if let Some(role) = &change.pre
				&& role.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_role_deleted(&self, id: RoleId) -> bool {
		self.changes.role.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|r| r.id) == Some(id)
		})
	}

	fn is_role_deleted_by_name(&self, name: &str) -> bool {
		self.changes.role.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change.pre.as_ref().map(|r| r.name == name).unwrap_or(false)
		})
	}
}
