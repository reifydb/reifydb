// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::{
	ast::ast::{alter::AstAlter, create::AstCreate, drop::AstDrop},
	token::token::TokenKind,
};

#[derive(Debug, Clone, PartialEq)]
pub struct AstToken {
	pub kind: TokenKind,
	pub fragment: Fragment,
}

macro_rules! impl_token_for_enum {
	($enum_type:ident, $( $variant:ident($inner:ty) ),+ $(,)?) => {
		impl $enum_type {
			pub fn token(&self) -> &Fragment {
				match self {
					$( $enum_type::$variant(inner) => &inner.token, )+
				}
			}
		}
	};
}

impl_token_for_enum!(
	AstCreate,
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
);

impl_token_for_enum!(
	AstAlter,
	Sequence(AstAlterSequence),
	Policy(AstAlterPolicy),
	AuthenticationMethod(AstAlterAuthenticationMethod),
	Table(AstAlterTable),
	RemoteNamespace(AstAlterRemoteNamespace),
	Identity(AstAlterIdentity),
);

impl_token_for_enum!(
	AstDrop,
	Table(AstDropTable),
	View(AstDropView),
	WindowedViewGroup(AstDropWindowedViewGroup),
	DurableSubscription(AstDropDurableSubscription),
	RingBuffer(AstDropRingBuffer),
	Queue(AstDropQueue),
	Namespace(AstDropNamespace),
	Dictionary(AstDropDictionary),
	Enum(AstDropSumType),
	Series(AstDropSeries),
	Identity(AstDropIdentity),
	IdentityAttribute(AstDropIdentityAttribute),
	Role(AstDropRole),
	Authentication(AstDropAuthentication),
	AuthenticationMethod(AstDropAuthenticationMethod),
	Policy(AstDropPolicy),
	Source(AstDropSource),
	Sink(AstDropSink),
	Procedure(AstDropProcedure),
	Handler(AstDropHandler),
	Test(AstDropTest),
	Binding(AstDropBinding),
	Relationship(AstDropRelationship),
	PrimaryKey(AstDropPrimaryKey),
);
