// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use reifydb_core::expression::Expression;
use reifydb_value::{
	fragment::Fragment,
	value::{duration::Duration, identity::IdentityKind, value_type::ValueType},
};

#[derive(Debug, Clone)]
pub struct CreateIdentityNode {
	pub name: Fragment,
	pub kind: IdentityKind,
	pub attributes: Vec<IdentityAttributeAssignment>,
}

#[derive(Debug, Clone)]
pub struct IdentityAttributeAssignment {
	pub name: Fragment,
	pub value: Expression,
}

#[derive(Debug, Clone)]
pub struct AlterIdentityNode {
	pub name: Fragment,
	pub attributes: Vec<IdentityAttributeAssignment>,
}

#[derive(Debug, Clone)]
pub struct CreateIdentityAttributeNode {
	pub name: Fragment,
	pub value_type: ValueType,
}

#[derive(Debug, Clone)]
pub struct CreateRoleNode {
	pub name: Fragment,
}

#[derive(Debug, Clone)]
pub struct GrantNode {
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug, Clone)]
pub struct RevokeNode {
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug, Clone)]
pub struct DropIdentityNode {
	pub name: Fragment,
	pub kind: IdentityKind,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropIdentityAttributeNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropRoleNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct CreateAuthenticationNode {
	pub user: Fragment,
	pub method: Fragment,
	pub config: collections::HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct DropAuthenticationNode {
	pub user: Fragment,
	pub method: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AlterMethodTtl {
	Keep,
	Set(Option<Duration>),
}

#[derive(Debug, Clone)]
pub struct CreateAuthenticationMethodNode {
	pub name: Fragment,
	pub ttl: Option<Duration>,
	pub promote_guest: bool,
	pub properties: collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct AlterAuthenticationMethodNode {
	pub name: Fragment,
	pub ttl: AlterMethodTtl,
	pub promote_guest: Option<bool>,
	pub properties: collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct DropAuthenticationMethodNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct CreatePolicyNode {
	pub name: Option<Fragment>,
	pub target_type: String,
	pub scope_namespace: Option<Fragment>,
	pub scope_object: Option<Fragment>,
	pub operations: Vec<PolicyOperationNode>,
}

#[derive(Debug, Clone)]
pub struct PolicyOperationNode {
	pub operation: String,
	pub body_source: String,
}

#[derive(Debug, Clone)]
pub struct AlterPolicyNode {
	pub target_type: String,
	pub name: Fragment,
	pub enable: bool,
}

#[derive(Debug, Clone)]
pub struct DropPolicyNode {
	pub target_type: String,
	pub name: Fragment,
	pub if_exists: bool,
}
