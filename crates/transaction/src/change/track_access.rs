// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	authentication::Authentication,
	authentication_method::AuthenticationMethod,
	identity::{GrantedRole, Identity, IdentityAttribute, IdentityAttributeValue, Role},
	policy::Policy,
};

use crate::change::{TransactionalCatalogChanges, entry::Change, operation::Operation};

impl TransactionalCatalogChanges {
	pub fn add_identity_change(&mut self, change: Change<Identity>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|u| u.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.identity.push(change);
		self.log.push(Operation::Identity {
			id,
			op,
		});
	}

	pub fn add_role_change(&mut self, change: Change<Role>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|r| r.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.role.push(change);
		self.log.push(Operation::Role {
			id,
			op,
		});
	}

	pub fn add_granted_role_change(&mut self, change: Change<GrantedRole>) {
		let identity = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|ur| ur.identity)
			.expect("Change must have either pre or post state");
		let role = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|ur| ur.role_id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.granted_role.push(change);
		self.log.push(Operation::GrantedRole {
			identity,
			role,
			op,
		});
	}

	pub fn add_identity_attribute_change(&mut self, change: Change<IdentityAttribute>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|a| a.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.identity_attribute.push(change);
		self.log.push(Operation::IdentityAttribute {
			id,
			op,
		});
	}

	pub fn add_identity_attribute_value_change(&mut self, change: Change<IdentityAttributeValue>) {
		let identity = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|v| v.identity)
			.expect("Change must have either pre or post state");
		let attribute = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|v| v.attribute)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.identity_attribute_value.push(change);
		self.log.push(Operation::IdentityAttributeValue {
			identity,
			attribute,
			op,
		});
	}

	pub fn add_authentication_change(&mut self, change: Change<Authentication>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|a| a.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.authentication.push(change);
		self.log.push(Operation::Authentication {
			id,
			op,
		});
	}

	pub fn add_authentication_method_change(&mut self, change: Change<AuthenticationMethod>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|m| m.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.authentication_method.push(change);
		self.log.push(Operation::AuthenticationMethod {
			id,
			op,
		});
	}

	pub fn add_policy_change(&mut self, change: Change<Policy>) {
		let id = change
			.post
			.as_ref()
			.or(change.pre.as_ref())
			.map(|p| p.id)
			.expect("Change must have either pre or post state");
		let op = change.op;
		self.policy.push(change);
		self.log.push(Operation::Policy {
			id,
			op,
		});
	}
}
