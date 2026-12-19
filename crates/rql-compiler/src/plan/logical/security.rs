// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_rql_plan::nodes::security::AlterMethodTtl;
use reifydb_rql_syntax::ast::ast::{
	column::AstType,
	identity::{AstAlterPolicyAction, AstBodyEntry, AstPolicyOperationEntry, AstPolicyScope, AstPolicyTargetType},
};
use reifydb_value::{
	fragment::Fragment,
	value::{duration::Duration, identity::IdentityKind},
};

#[derive(Debug)]
pub struct CreateIdentityNode {
	pub name: Fragment,
	pub kind: IdentityKind,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug)]
pub struct AlterIdentityNode {
	pub name: Fragment,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug)]
pub struct CreateIdentityAttributeNode {
	pub name: Fragment,
	pub value_type: AstType,
}

#[derive(Debug)]
pub struct CreateRoleNode {
	pub name: Fragment,
}

#[derive(Debug)]
pub struct GrantNode {
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug)]
pub struct RevokeNode {
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug)]
pub struct DropIdentityNode {
	pub name: Fragment,
	pub kind: IdentityKind,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropIdentityAttributeNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropRoleNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct CreateAuthenticationNode {
	pub user: Fragment,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug)]
pub struct DropAuthenticationNode {
	pub user: Fragment,
	pub if_exists: bool,
	pub method: Fragment,
}

#[derive(Debug)]
pub struct CreateAuthenticationMethodNode {
	pub name: Fragment,
	pub ttl: Option<Duration>,
	pub promote_guest: bool,
	pub properties: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct AlterAuthenticationMethodNode {
	pub name: Fragment,
	pub ttl: AlterMethodTtl,
	pub promote_guest: Option<bool>,
	pub properties: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct DropAuthenticationMethodNode {
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct CreatePolicyNode {
	pub name: Option<Fragment>,
	pub target_type: AstPolicyTargetType,
	pub scope: AstPolicyScope,
	pub operations: Vec<AstPolicyOperationEntry>,
}

#[derive(Debug)]
pub struct AlterPolicyNode {
	pub target_type: AstPolicyTargetType,
	pub name: Fragment,
	pub action: AstAlterPolicyAction,
}

#[derive(Debug)]
pub struct DropPolicyNode {
	pub target_type: AstPolicyTargetType,
	pub name: Fragment,
	pub if_exists: bool,
}
