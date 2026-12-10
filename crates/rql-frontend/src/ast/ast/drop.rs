// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::identity::{
			AstDropAuthentication, AstDropAuthenticationMethod, AstDropIdentity, AstDropIdentityAttribute,
			AstDropPolicy, AstDropRole,
		},
		identifier::{
			MaybeQualifiedBindingIdentifier, MaybeQualifiedDeferredViewIdentifier,
			MaybeQualifiedDictionaryIdentifier, MaybeQualifiedHandlerIdentifier,
			MaybeQualifiedNamespaceIdentifier, MaybeQualifiedProcedureIdentifier,
			MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
			MaybeQualifiedSeriesIdentifier, MaybeQualifiedSinkIdentifier, MaybeQualifiedSourceIdentifier,
			MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier, MaybeQualifiedTestIdentifier,
			MaybeQualifiedViewIdentifier,
		},
	},
	bump::BumpFragment,
	token::token::Token,
};

#[derive(Debug, Clone, PartialEq)]
pub enum AstDrop<'bump> {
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropTable<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropWindowedViewGroup<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub group: MaybeQualifiedDeferredViewIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropDurableSubscription<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub subscription: MaybeQualifiedDeferredViewIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropView<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub view: MaybeQualifiedViewIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRingBuffer<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropQueue<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub queue: MaybeQualifiedQueueIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSeries<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub series: MaybeQualifiedSeriesIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropNamespace<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub namespace: MaybeQualifiedNamespaceIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropDictionary<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub dictionary: MaybeQualifiedDictionaryIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSumType<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub sumtype: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSource<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub source: MaybeQualifiedSourceIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSink<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub sink: MaybeQualifiedSinkIdentifier<'bump>,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropProcedure<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub procedure: MaybeQualifiedProcedureIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropHandler<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub handler: MaybeQualifiedHandlerIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropTest<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub test: MaybeQualifiedTestIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropBinding<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub binding: MaybeQualifiedBindingIdentifier<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRelationship<'bump> {
	pub token: Token<'bump>,
	pub if_exists: bool,
	pub name: BumpFragment<'bump>,
	pub source: MaybeQualifiedTableIdentifier<'bump>,
}
