// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::identity::IdentityKind;

use crate::{
	ast::ast::{Ast, column::AstType},
	bump::BumpFragment,
	token::token::Token,
};

#[derive(Debug)]
pub struct AstCreateIdentity<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub kind: IdentityKind,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug)]
pub struct AstAlterIdentity<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateIdentityAttribute<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub value_type: AstType<'bump>,
}

#[derive(Debug)]
pub struct AstCreateRole<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstGrant<'bump> {
	pub token: Token<'bump>,
	pub role: BumpFragment<'bump>,
	pub user: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstRevoke<'bump> {
	pub token: Token<'bump>,
	pub role: BumpFragment<'bump>,
	pub user: BumpFragment<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropIdentity<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub kind: IdentityKind,
	pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropIdentityAttribute<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRole<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct AstBodyEntry<'bump> {
	pub key: BumpFragment<'bump>,
	pub value: Ast<'bump>,
}

#[derive(Debug)]
pub struct AstCreateAuthentication<'bump> {
	pub token: Token<'bump>,
	pub user: BumpFragment<'bump>,
	pub entries: Vec<AstBodyEntry<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropAuthentication<'bump> {
	pub token: Token<'bump>,
	pub user: BumpFragment<'bump>,
	pub if_exists: bool,
	pub method: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstAuthenticationMethodSetting<'bump> {
	pub key: BumpFragment<'bump>,
	pub value: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstCreateAuthenticationMethod<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub ttl: Token<'bump>,
	pub promote_guest: Option<Token<'bump>>,
	pub settings: Vec<AstAuthenticationMethodSetting<'bump>>,
}

#[derive(Debug)]
pub struct AstAlterAuthenticationMethod<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub ttl: Option<Token<'bump>>,
	pub promote_guest: Option<Token<'bump>>,
	pub settings: Vec<AstAuthenticationMethodSetting<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropAuthenticationMethod<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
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

#[derive(Debug)]
pub enum AstPolicyScope<'bump> {
	Specific(Vec<BumpFragment<'bump>>),

	NamespaceWide(BumpFragment<'bump>),

	Global,
}

#[derive(Debug)]
pub struct AstPolicyOperationEntry<'bump> {
	pub operation: BumpFragment<'bump>,
	pub body: Vec<Ast<'bump>>,
	pub body_source: String,
}

#[derive(Debug)]
pub struct AstCreatePolicy<'bump> {
	pub token: Token<'bump>,
	pub name: Option<BumpFragment<'bump>>,
	pub target_type: AstPolicyTargetType,
	pub scope: AstPolicyScope<'bump>,
	pub operations: Vec<AstPolicyOperationEntry<'bump>>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstAlterPolicyAction {
	Enable,
	Disable,
}

#[derive(Debug)]
pub struct AstAlterPolicy<'bump> {
	pub token: Token<'bump>,
	pub target_type: AstPolicyTargetType,
	pub name: BumpFragment<'bump>,
	pub action: AstAlterPolicyAction,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropPolicy<'bump> {
	pub token: Token<'bump>,
	pub target_type: AstPolicyTargetType,
	pub name: BumpFragment<'bump>,
	pub if_exists: bool,
}
