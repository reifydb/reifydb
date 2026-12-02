// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	authentication::{Authentication, AuthenticationId},
	authentication_method::{AuthenticationMethod, AuthenticationMethodId},
	identity::{
		GrantedRole, Identity, IdentityAttribute, IdentityAttributeId, IdentityAttributeValue, Role, RoleId,
	},
	policy::{Policy, PolicyId},
};
use reifydb_value::value::identity::IdentityId;

use crate::{
	change::{
		TransactionalAuthenticationChanges, TransactionalAuthenticationMethodChanges,
		TransactionalGrantedRoleChanges, TransactionalIdentityAttributeChanges,
		TransactionalIdentityAttributeValueChanges, TransactionalIdentityChanges, TransactionalPolicyChanges,
		TransactionalRoleChanges,
	},
	transaction::query::QueryTransaction,
};

impl TransactionalIdentityChanges for QueryTransaction {
	fn find_identity(&self, _id: IdentityId) -> Option<&Identity> {
		None
	}

	fn find_identity_by_name(&self, _name: &str) -> Option<&Identity> {
		None
	}

	fn is_identity_deleted(&self, _id: IdentityId) -> bool {
		false
	}

	fn is_identity_name_vacated(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalRoleChanges for QueryTransaction {
	fn find_role(&self, _id: RoleId) -> Option<&Role> {
		None
	}

	fn find_role_by_name(&self, _name: &str) -> Option<&Role> {
		None
	}

	fn is_role_deleted(&self, _id: RoleId) -> bool {
		false
	}

	fn is_role_deleted_by_name(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalGrantedRoleChanges for QueryTransaction {
	fn find_granted_roles_for_identity(&self, _identity: IdentityId) -> Vec<&GrantedRole> {
		Vec::new()
	}

	fn is_granted_role_deleted(&self, _identity: IdentityId, _role: RoleId) -> bool {
		false
	}
}

impl TransactionalIdentityAttributeChanges for QueryTransaction {
	fn find_identity_attribute(&self, _id: IdentityAttributeId) -> Option<&IdentityAttribute> {
		None
	}

	fn find_identity_attribute_by_name(&self, _name: &str) -> Option<&IdentityAttribute> {
		None
	}

	fn is_identity_attribute_deleted(&self, _id: IdentityAttributeId) -> bool {
		false
	}

	fn is_identity_attribute_deleted_by_name(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalIdentityAttributeValueChanges for QueryTransaction {
	fn find_identity_attribute_value(
		&self,
		_identity: IdentityId,
		_attribute: IdentityAttributeId,
	) -> Option<&IdentityAttributeValue> {
		None
	}

	fn find_identity_attribute_values_for_identity(&self, _identity: IdentityId) -> Vec<&IdentityAttributeValue> {
		Vec::new()
	}

	fn find_identity_attribute_values_for_attribute(
		&self,
		_attribute: IdentityAttributeId,
	) -> Vec<&IdentityAttributeValue> {
		Vec::new()
	}

	fn is_identity_attribute_value_deleted(&self, _identity: IdentityId, _attribute: IdentityAttributeId) -> bool {
		false
	}
}

impl TransactionalPolicyChanges for QueryTransaction {
	fn find_policy(&self, _id: PolicyId) -> Option<&Policy> {
		None
	}

	fn find_policy_by_name(&self, _name: &str) -> Option<&Policy> {
		None
	}

	fn is_policy_deleted_by_name(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalAuthenticationMethodChanges for QueryTransaction {
	fn find_authentication_method(&self, _id: AuthenticationMethodId) -> Option<&AuthenticationMethod> {
		None
	}

	fn find_authentication_method_by_name(&self, _name: &str) -> Option<&AuthenticationMethod> {
		None
	}

	fn is_authentication_method_deleted_by_name(&self, _name: &str) -> bool {
		false
	}
}

impl TransactionalAuthenticationChanges for QueryTransaction {
	fn find_authentication(&self, _id: AuthenticationId) -> Option<&Authentication> {
		None
	}

	fn find_authentication_by_identity_and_method(
		&self,
		_identity: IdentityId,
		_method: &str,
	) -> Option<&Authentication> {
		None
	}

	fn is_authentication_deleted(&self, _id: AuthenticationId) -> bool {
		false
	}

	fn is_authentication_deleted_by_identity_and_method(&self, _identity: IdentityId, _method: &str) -> bool {
		false
	}
}
