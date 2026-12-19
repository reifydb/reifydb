// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_rql_plan::nodes::security::AlterMethodTtl;
use reifydb_rql_syntax::{
	ast::ast::{
		column::AstType,
		identity::{
			AstAlterPolicyAction, AstBodyEntry, AstPolicyOperationEntry, AstPolicyScope,
			AstPolicyTargetType,
		},
	},
	bump::BumpFragment,
};
use reifydb_value::value::{duration::Duration, identity::IdentityKind};

#[derive(Debug)]
pub struct CreateIdentityNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub kind: IdentityKind,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug)]
pub struct AlterIdentityNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug)]
pub struct CreateIdentityAttributeNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub value_type: AstType<'bump>,
}

#[derive(Debug)]
pub struct CreateRoleNode<'bump> {
	pub name: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct GrantNode<'bump> {
	pub role: BumpFragment<'bump>,
	pub user: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct RevokeNode<'bump> {
	pub role: BumpFragment<'bump>,
	pub user: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct DropIdentityNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub kind: IdentityKind,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropIdentityAttributeNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropRoleNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct CreateAuthenticationNode<'bump> {
	pub user: BumpFragment<'bump>,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug)]
pub struct DropAuthenticationNode<'bump> {
	pub user: BumpFragment<'bump>,
	pub if_exists: bool,
	pub method: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct CreateAuthenticationMethodNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub ttl: Option<Duration>,
	pub promote_guest: bool,
	pub properties: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct AlterAuthenticationMethodNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub ttl: AlterMethodTtl,
	pub promote_guest: Option<bool>,
	pub properties: BTreeMap<String, String>,
}

#[derive(Debug)]
pub struct DropAuthenticationMethodNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct CreatePolicyNode<'bump> {
	pub name: Option<BumpFragment<'bump>>,
	pub target_type: AstPolicyTargetType,
	pub scope: AstPolicyScope<'bump>,
	pub operations: Vec<AstPolicyOperationEntry<'bump>>,
}

#[derive(Debug)]
pub struct AlterPolicyNode<'bump> {
	pub target_type: AstPolicyTargetType,
	pub name: BumpFragment<'bump>,
	pub action: AstAlterPolicyAction,
}

#[derive(Debug)]
pub struct DropPolicyNode<'bump> {
	pub target_type: AstPolicyTargetType,
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}
