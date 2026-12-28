// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::identity::{
		AstDropAuthentication, AstDropAuthenticationMethod, AstDropIdentity, AstDropIdentityAttribute,
		AstDropPolicy, AstDropRole,
	},
	identifier::{
		MaybeQualifiedBindingIdentifier, MaybeQualifiedDeferredViewIdentifier,
		MaybeQualifiedDictionaryIdentifier, MaybeQualifiedHandlerIdentifier, MaybeQualifiedNamespaceIdentifier,
		MaybeQualifiedProcedureIdentifier, MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
		MaybeQualifiedSeriesIdentifier, MaybeQualifiedSinkIdentifier, MaybeQualifiedSourceIdentifier,
		MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier, MaybeQualifiedTestIdentifier,
		MaybeQualifiedViewIdentifier,
	},
};

#[derive(Debug, Clone, PartialEq)]
pub enum AstDrop {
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropTable {
	pub token: Fragment,
	pub if_exists: bool,
	pub table: MaybeQualifiedTableIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropWindowedViewGroup {
	pub token: Fragment,
	pub if_exists: bool,
	pub group: MaybeQualifiedDeferredViewIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropDurableSubscription {
	pub token: Fragment,
	pub if_exists: bool,
	pub subscription: MaybeQualifiedDeferredViewIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropView {
	pub token: Fragment,
	pub if_exists: bool,
	pub view: MaybeQualifiedViewIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRingBuffer {
	pub token: Fragment,
	pub if_exists: bool,
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropQueue {
	pub token: Fragment,
	pub if_exists: bool,
	pub queue: MaybeQualifiedQueueIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSeries {
	pub token: Fragment,
	pub if_exists: bool,
	pub series: MaybeQualifiedSeriesIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropNamespace {
	pub token: Fragment,
	pub if_exists: bool,
	pub namespace: MaybeQualifiedNamespaceIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropDictionary {
	pub token: Fragment,
	pub if_exists: bool,
	pub dictionary: MaybeQualifiedDictionaryIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSumType {
	pub token: Fragment,
	pub if_exists: bool,
	pub sumtype: MaybeQualifiedSumTypeIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSource {
	pub token: Fragment,
	pub if_exists: bool,
	pub source: MaybeQualifiedSourceIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropSink {
	pub token: Fragment,
	pub if_exists: bool,
	pub sink: MaybeQualifiedSinkIdentifier,
	pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropProcedure {
	pub token: Fragment,
	pub if_exists: bool,
	pub procedure: MaybeQualifiedProcedureIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropHandler {
	pub token: Fragment,
	pub if_exists: bool,
	pub handler: MaybeQualifiedHandlerIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropTest {
	pub token: Fragment,
	pub if_exists: bool,
	pub test: MaybeQualifiedTestIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropBinding {
	pub token: Fragment,
	pub if_exists: bool,
	pub binding: MaybeQualifiedBindingIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropRelationship {
	pub token: Fragment,
	pub if_exists: bool,
	pub name: Fragment,
	pub source: MaybeQualifiedTableIdentifier,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDropPrimaryKey {
	pub token: Fragment,
	pub if_exists: bool,
	pub table: MaybeQualifiedTableIdentifier,
}
