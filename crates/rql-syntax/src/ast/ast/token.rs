// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::ast::{alter::AstAlter, create::AstCreate, drop::AstDrop},
	token::token::Token,
};

macro_rules! impl_token_for_enum {
	($enum_type:ident, $lt:lifetime, $( $variant:ident($inner:ty) ),+ $(,)?) => {
		impl<$lt> $enum_type<$lt> {
			pub fn token(&self) -> &Token<$lt> {
				match self {
					$( $enum_type::$variant(inner) => &inner.token, )+
				}
			}
		}
	};
}

impl_token_for_enum!(AstCreate, 'bump,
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
);

impl_token_for_enum!(AstAlter, 'bump,
	Sequence(AstAlterSequence<'bump>),
	Policy(AstAlterPolicy<'bump>),
	AuthenticationMethod(AstAlterAuthenticationMethod<'bump>),
	Table(AstAlterTable<'bump>),
	RemoteNamespace(AstAlterRemoteNamespace<'bump>),
	Identity(AstAlterIdentity<'bump>),
);

impl_token_for_enum!(AstDrop, 'bump,
	Table(AstDropTable<'bump>),
	View(AstDropView<'bump>),
	WindowedViewGroup(AstDropWindowedViewGroup<'bump>),
	DurableSubscription(AstDropDurableSubscription<'bump>),
	RingBuffer(AstDropRingBuffer<'bump>),
	Queue(AstDropQueue<'bump>),
	Namespace(AstDropNamespace<'bump>),
	Dictionary(AstDropDictionary<'bump>),
	Enum(AstDropSumType<'bump>),
	Series(AstDropSeries<'bump>),
	Identity(AstDropIdentity<'bump>),
	IdentityAttribute(AstDropIdentityAttribute<'bump>),
	Role(AstDropRole<'bump>),
	Authentication(AstDropAuthentication<'bump>),
	AuthenticationMethod(AstDropAuthenticationMethod<'bump>),
	Policy(AstDropPolicy<'bump>),
	Source(AstDropSource<'bump>),
	Sink(AstDropSink<'bump>),
	Procedure(AstDropProcedure<'bump>),
	Handler(AstDropHandler<'bump>),
	Test(AstDropTest<'bump>),
	Binding(AstDropBinding<'bump>),
	Relationship(AstDropRelationship<'bump>),
);
