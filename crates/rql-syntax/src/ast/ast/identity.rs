// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{fragment::Fragment, value::identity::IdentityKind};

use crate::ast::ast::{Ast, column::AstType, token::AstToken};

#[derive(Debug, PartialEq)]
pub struct AstCreateIdentity {
	pub token: Fragment,
	pub name: Fragment,
	pub kind: IdentityKind,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug, PartialEq)]
pub struct AstAlterIdentity {
	pub token: Fragment,
	pub name: Fragment,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateIdentityAttribute {
	pub token: Fragment,
	pub name: Fragment,
	pub value_type: AstType,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateRole {
	pub token: Fragment,
	pub name: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstGrant {
	pub token: Fragment,
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstRevoke {
	pub token: Fragment,
	pub role: Fragment,
	pub user: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropIdentity {
	pub token: Fragment,
	pub name: Fragment,
	pub kind: IdentityKind,
	pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropIdentityAttribute {
	pub token: Fragment,
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRole {
	pub token: Fragment,
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, PartialEq)]
pub struct AstBodyEntry {
	pub key: Fragment,
	pub value: Ast,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateAuthentication {
	pub token: Fragment,
	pub user: Fragment,
	pub entries: Vec<AstBodyEntry>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropAuthentication {
	pub token: Fragment,
	pub user: Fragment,
	pub if_exists: bool,
	pub method: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstAuthenticationMethodSetting {
	pub key: Fragment,
	pub value: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateAuthenticationMethod {
	pub token: Fragment,
	pub name: Fragment,
	pub ttl: AstToken,
	pub promote_guest: Option<AstToken>,
	pub settings: Vec<AstAuthenticationMethodSetting>,
}

#[derive(Debug, PartialEq)]
pub struct AstAlterAuthenticationMethod {
	pub token: Fragment,
	pub name: Fragment,
	pub ttl: Option<AstToken>,
	pub promote_guest: Option<AstToken>,
	pub settings: Vec<AstAuthenticationMethodSetting>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropAuthenticationMethod {
	pub token: Fragment,
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstPolicyTargetType {
	Table,
	Column,
	Namespace,
	Procedure,
	Function,
	EphemeralSubscription,
	Series,
	Dictionary,
	Session,
	Feature,
	View,
	RingBuffer,
	DurableSubscription,
}

impl AstPolicyTargetType {
	pub fn as_str(&self) -> &'static str {
		match self {
			AstPolicyTargetType::Table => "table",
			AstPolicyTargetType::Column => "column",
			AstPolicyTargetType::Namespace => "namespace",
			AstPolicyTargetType::Procedure => "procedure",
			AstPolicyTargetType::Function => "function",
			AstPolicyTargetType::EphemeralSubscription => "ephemeral subscription",
			AstPolicyTargetType::Series => "series",
			AstPolicyTargetType::Dictionary => "dictionary",
			AstPolicyTargetType::Session => "session",
			AstPolicyTargetType::Feature => "feature",
			AstPolicyTargetType::View => "view",
			AstPolicyTargetType::RingBuffer => "ringbuffer",
			AstPolicyTargetType::DurableSubscription => "durable subscription",
		}
	}
}

#[derive(Debug, PartialEq)]
pub enum AstPolicyScope {
	Specific(Vec<Fragment>),

	NamespaceWide(Fragment),

	Global,
}

#[derive(Debug, PartialEq)]
pub struct AstPolicyOperationEntry {
	pub operation: Fragment,
	pub body: Vec<Ast>,
	pub body_source: String,
}

#[derive(Debug, PartialEq)]
pub struct AstCreatePolicy {
	pub token: Fragment,
	pub name: Option<Fragment>,
	pub target_type: AstPolicyTargetType,
	pub scope: AstPolicyScope,
	pub operations: Vec<AstPolicyOperationEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstAlterPolicyAction {
	Enable,
	Disable,
}

#[derive(Debug, PartialEq)]
pub struct AstAlterPolicy {
	pub token: Fragment,
	pub target_type: AstPolicyTargetType,
	pub name: Fragment,
	pub action: AstAlterPolicyAction,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropPolicy {
	pub token: Fragment,
	pub target_type: AstPolicyTargetType,
	pub name: Fragment,
	pub if_exists: bool,
}
