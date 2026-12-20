// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		Ast,
		column::{AstCreateColumnProperty, AstCreateIndex, AstCreatePrimaryKey},
		create_object::{
			AstCreateDictionary, AstCreateNamespace, AstCreateProcedure, AstCreateQueue,
			AstCreateRemoteNamespace, AstCreateRingBuffer, AstCreateSeries, AstCreateSumType,
			AstCreateTable, AstCreateTest,
		},
		create_view::{
			AstCreateDeferredView, AstCreateDeferredWindowedViewGroup, AstCreateDurableSubscription,
			AstCreateTransactionalView,
		},
		handler::{AstCreateEvent, AstCreateHandler, AstCreateMigration},
		identity::{
			AstCreateAuthentication, AstCreateAuthenticationMethod, AstCreateIdentity,
			AstCreateIdentityAttribute, AstCreatePolicy, AstCreateRole,
		},
	},
	identifier::{
		MaybeQualifiedBindingIdentifier, MaybeQualifiedIdentifier, MaybeQualifiedProcedureIdentifier,
		MaybeQualifiedSinkIdentifier, MaybeQualifiedSourceIdentifier, MaybeQualifiedTableIdentifier,
	},
};

#[derive(Debug, PartialEq)]
pub enum AstCreate {
	DeferredView(AstCreateDeferredView),
	DeferredWindowedViewGroup(AstCreateDeferredWindowedViewGroup),
	DurableSubscription(AstCreateDurableSubscription),
	TransactionalView(AstCreateTransactionalView),
	Namespace(AstCreateNamespace),
	RemoteNamespace(AstCreateRemoteNamespace),
	Series(AstCreateSeries),
	Table(AstCreateTable),
	RingBuffer(AstCreateRingBuffer),
	Queue(AstCreateQueue),
	Dictionary(AstCreateDictionary),
	Enum(AstCreateSumType),
	Index(AstCreateIndex),
	PrimaryKey(AstCreatePrimaryKey),
	ColumnProperty(AstCreateColumnProperty),
	Procedure(AstCreateProcedure),
	Event(AstCreateEvent),
	Handler(AstCreateHandler),
	Identity(AstCreateIdentity),
	IdentityAttribute(AstCreateIdentityAttribute),
	Role(AstCreateRole),
	Authentication(AstCreateAuthentication),
	AuthenticationMethod(AstCreateAuthenticationMethod),
	Policy(AstCreatePolicy),
	Migration(AstCreateMigration),
	Test(AstCreateTest),
	Source(AstCreateSource),
	Sink(AstCreateSink),
	Binding(AstCreateBinding),
	Relationship(AstCreateRelationship),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstBindingProtocol {
	pub kind: AstBindingProtocolKind,
	pub method: Option<Fragment>,
	pub path: Option<Fragment>,
	pub rpc_name: Option<Fragment>,
	pub format: Option<Fragment>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstBindingProtocolKind {
	Http,
	Grpc,
	Ws,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateBinding {
	pub token: Fragment,
	pub name: MaybeQualifiedBindingIdentifier,
	pub procedure: MaybeQualifiedProcedureIdentifier,
	pub protocol: AstBindingProtocol,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AstRelationshipCardinality {
	OneToOne,
	ManyToOne,
	OneToMany,
	ManyToMany,
}

impl AstRelationshipCardinality {
	pub fn as_str(&self) -> &'static str {
		match self {
			AstRelationshipCardinality::OneToOne => "1:1",
			AstRelationshipCardinality::ManyToOne => "N:1",
			AstRelationshipCardinality::OneToMany => "1:N",
			AstRelationshipCardinality::ManyToMany => "N:M",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"1:1" => Some(AstRelationshipCardinality::OneToOne),
			"N:1" => Some(AstRelationshipCardinality::ManyToOne),
			"1:N" => Some(AstRelationshipCardinality::OneToMany),
			"N:M" => Some(AstRelationshipCardinality::ManyToMany),
			_ => None,
		}
	}

	pub fn requires_junction(&self) -> bool {
		matches!(self, Self::ManyToMany)
	}
}

#[derive(Debug, PartialEq)]
pub struct AstRelationshipJunction {
	pub table: MaybeQualifiedTableIdentifier,
	pub source_column: Fragment,
	pub target_column: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateRelationship {
	pub token: Fragment,
	pub name: Fragment,
	pub source: MaybeQualifiedTableIdentifier,
	pub source_column: Fragment,
	pub target: MaybeQualifiedTableIdentifier,
	pub target_column: Fragment,
	pub junction: Option<AstRelationshipJunction>,
	pub cardinality: AstRelationshipCardinality,
}

#[derive(Debug, PartialEq)]
pub struct AstConfigPair {
	pub key: Fragment,
	pub value: Ast,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateSource {
	pub token: Fragment,
	pub name: MaybeQualifiedSourceIdentifier,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair>,
	pub target: MaybeQualifiedIdentifier,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateSink {
	pub token: Fragment,
	pub name: MaybeQualifiedSinkIdentifier,
	pub source: MaybeQualifiedIdentifier,
	pub connector: Fragment,
	pub config: Vec<AstConfigPair>,
}
