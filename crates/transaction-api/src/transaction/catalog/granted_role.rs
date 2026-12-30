// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackGrantedRoleChangeOperations,
	identity::{GrantedRole, RoleId},
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	change::{
		TransactionalGrantedRoleChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::granted_role::{GrantedRolePostCreateContext, GrantedRolePreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackGrantedRoleChangeOperations for AdminTransaction {
	fn track_granted_role_created(&mut self, granted_role: GrantedRole) -> Result<(), ValueError> {
		self.interceptors.granted_role_post_create.execute(GrantedRolePostCreateContext::new(&granted_role))?;
		let change = Change {
			pre: None,
			post: Some(granted_role),
			op: OperationType::Create,
		};
		self.changes.add_granted_role_change(change);
		Ok(())
	}

	fn track_granted_role_deleted(&mut self, granted_role: GrantedRole) -> Result<(), ValueError> {
		self.interceptors.granted_role_pre_delete.execute(GrantedRolePreDeleteContext::new(&granted_role))?;
		let change = Change {
			pre: Some(granted_role),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_granted_role_change(change);
		Ok(())
	}
}

impl TransactionalGrantedRoleChanges for AdminTransaction {
	fn find_granted_roles_for_identity(&self, identity: IdentityId) -> Vec<&GrantedRole> {
		self.changes.granted_role.find_all_latest(
			|granted| granted.identity,
			identity,
			|granted| granted.role_id,
		)
	}

	fn is_granted_role_deleted(&self, identity: IdentityId, role: RoleId) -> bool {
		self.changes.granted_role.is_gone(|granted| (granted.identity, granted.role_id), (identity, role))
	}
}
