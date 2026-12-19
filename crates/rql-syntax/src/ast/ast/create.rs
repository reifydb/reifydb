// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{
			Ast,
			column::{AstCreateColumnProperty, AstCreateIndex, AstCreatePrimaryKey},
			create_object::{
				AstCreateDictionary, AstCreateNamespace, AstCreateProcedure, AstCreateQueue,
				AstCreateRemoteNamespace, AstCreateRingBuffer, AstCreateSeries, AstCreateSumType,
				AstCreateTable, AstCreateTest,
			},
			create_view::{
				AstCreateDeferredView, AstCreateDeferredWindowedViewGroup,
				AstCreateDurableSubscription, AstCreateTransactionalView,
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
	},
	bump::BumpFragment,
	token::token::Token,
};

#[derive(Debug)]
pub enum AstCreate<'bump> {
	DeferredView(AstCreateDeferredView<'bump>),
	DeferredWindowedViewGroup(AstCreateDeferredWindowedViewGroup<'bump>),
	DurableSubscription(AstCreateDurableSubscription<'bump>),
	TransactionalView(AstCreateTransactionalView<'bump>),
	Namespace(AstCreateNamespace<'bump>),
	RemoteNamespace(AstCreateRemoteNamespace<'bump>),
	Series(AstCreateSeries<'bump>),
	Table(AstCreateTable<'bump>),
	RingBuffer(AstCreateRingBuffer<'bump>),
	Queue(AstCreateQueue<'bump>),
	Dictionary(AstCreateDictionary<'bump>),
	Enum(AstCreateSumType<'bump>),
	Index(AstCreateIndex<'bump>),
	PrimaryKey(AstCreatePrimaryKey<'bump>),
	ColumnProperty(AstCreateColumnProperty<'bump>),
	Procedure(AstCreateProcedure<'bump>),
	Event(AstCreateEvent<'bump>),
	Handler(AstCreateHandler<'bump>),
	Identity(AstCreateIdentity<'bump>),
	IdentityAttribute(AstCreateIdentityAttribute<'bump>),
	Role(AstCreateRole<'bump>),
	Authentication(AstCreateAuthentication<'bump>),
	AuthenticationMethod(AstCreateAuthenticationMethod<'bump>),
	Policy(AstCreatePolicy<'bump>),
	Migration(AstCreateMigration<'bump>),
	Test(AstCreateTest<'bump>),
	Source(AstCreateSource<'bump>),
	Sink(AstCreateSink<'bump>),
	Binding(AstCreateBinding<'bump>),
	Relationship(AstCreateRelationship<'bump>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstBindingProtocol<'bump> {
	pub kind: AstBindingProtocolKind,
	pub method: Option<BumpFragment<'bump>>,
	pub path: Option<BumpFragment<'bump>>,
	pub rpc_name: Option<BumpFragment<'bump>>,
	pub format: Option<BumpFragment<'bump>>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstBindingProtocolKind {
	Http,
	Grpc,
	Ws,
}

#[derive(Debug)]
pub struct AstCreateBinding<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedBindingIdentifier<'bump>,
	pub procedure: MaybeQualifiedProcedureIdentifier<'bump>,
	pub protocol: AstBindingProtocol<'bump>,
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

#[derive(Debug)]
pub struct AstRelationshipJunction<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub source_column: BumpFragment<'bump>,
	pub target_column: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstCreateRelationship<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub source: MaybeQualifiedTableIdentifier<'bump>,
	pub source_column: BumpFragment<'bump>,
	pub target: MaybeQualifiedTableIdentifier<'bump>,
	pub target_column: BumpFragment<'bump>,
	pub junction: Option<AstRelationshipJunction<'bump>>,
	pub cardinality: AstRelationshipCardinality,
}

#[derive(Debug)]
pub struct AstConfigPair<'bump> {
	pub key: BumpFragment<'bump>,
	pub value: Ast<'bump>,
}

#[derive(Debug)]
pub struct AstCreateSource<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedSourceIdentifier<'bump>,
	pub connector: BumpFragment<'bump>,
	pub config: Vec<AstConfigPair<'bump>>,
	pub target: MaybeQualifiedIdentifier<'bump>,
}

#[derive(Debug)]
pub struct AstCreateSink<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedSinkIdentifier<'bump>,
	pub source: MaybeQualifiedIdentifier<'bump>,
	pub connector: BumpFragment<'bump>,
	pub config: Vec<AstConfigPair<'bump>>,
}
