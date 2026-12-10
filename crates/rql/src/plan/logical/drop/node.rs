// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::identifier::{
		MaybeQualifiedBindingIdentifier, MaybeQualifiedDeferredViewIdentifier,
		MaybeQualifiedDictionaryIdentifier, MaybeQualifiedHandlerIdentifier, MaybeQualifiedProcedureIdentifier,
		MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier,
		MaybeQualifiedSinkIdentifier, MaybeQualifiedSourceIdentifier, MaybeQualifiedSumTypeIdentifier,
		MaybeQualifiedTableIdentifier, MaybeQualifiedTestIdentifier, MaybeQualifiedViewIdentifier,
	},
	bump::BumpFragment,
};

#[derive(Debug)]
pub struct DropNamespaceNode<'bump> {
	pub segments: Vec<BumpFragment<'bump>>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropTableNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropProcedureNode<'bump> {
	pub procedure: MaybeQualifiedProcedureIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropHandlerNode<'bump> {
	pub handler: MaybeQualifiedHandlerIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropTestNode<'bump> {
	pub test: MaybeQualifiedTestIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropViewNode<'bump> {
	pub view: MaybeQualifiedViewIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropQueueNode<'bump> {
	pub queue: MaybeQualifiedQueueIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropRingBufferNode<'bump> {
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropDictionaryNode<'bump> {
	pub dictionary: MaybeQualifiedDictionaryIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSumTypeNode<'bump> {
	pub sumtype: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSeriesNode<'bump> {
	pub series: MaybeQualifiedSeriesIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSourceNode<'bump> {
	pub source: MaybeQualifiedSourceIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropDurableSubscriptionNode<'bump> {
	pub subscription: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropWindowedViewGroupNode<'bump> {
	pub group: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropSinkNode<'bump> {
	pub sink: MaybeQualifiedSinkIdentifier<'bump>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropBindingNode<'bump> {
	pub binding: MaybeQualifiedBindingIdentifier<'bump>,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropRelationshipNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub source: MaybeQualifiedTableIdentifier<'bump>,
	pub if_exists: bool,
}
