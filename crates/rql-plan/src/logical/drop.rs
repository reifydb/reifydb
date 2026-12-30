// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::identifier::{
	MaybeQualifiedBindingIdentifier, MaybeQualifiedDeferredViewIdentifier, MaybeQualifiedDictionaryIdentifier,
	MaybeQualifiedHandlerIdentifier, MaybeQualifiedProcedureIdentifier, MaybeQualifiedQueueIdentifier,
	MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier, MaybeQualifiedSinkIdentifier,
	MaybeQualifiedSourceIdentifier, MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier,
	MaybeQualifiedTestIdentifier, MaybeQualifiedViewIdentifier,
};
use reifydb_value::fragment::Fragment;

#[derive(Debug)]
pub struct DropNamespaceNode {
	pub segments: Vec<Fragment>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropTableNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropProcedureNode {
	pub procedure: MaybeQualifiedProcedureIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropHandlerNode {
	pub handler: MaybeQualifiedHandlerIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropTestNode {
	pub test: MaybeQualifiedTestIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropViewNode {
	pub view: MaybeQualifiedViewIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropQueueNode {
	pub queue: MaybeQualifiedQueueIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropRingBufferNode {
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropDictionaryNode {
	pub dictionary: MaybeQualifiedDictionaryIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSumTypeNode {
	pub sumtype: MaybeQualifiedSumTypeIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSeriesNode {
	pub series: MaybeQualifiedSeriesIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropSourceNode {
	pub source: MaybeQualifiedSourceIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropDurableSubscriptionNode {
	pub subscription: MaybeQualifiedDeferredViewIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropWindowedViewGroupNode {
	pub group: MaybeQualifiedDeferredViewIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropSinkNode {
	pub sink: MaybeQualifiedSinkIdentifier,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug)]
pub struct DropBindingNode {
	pub binding: MaybeQualifiedBindingIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropRelationshipNode {
	pub name: Fragment,
	pub source: MaybeQualifiedTableIdentifier,
	pub if_exists: bool,
}

#[derive(Debug)]
pub struct DropPrimaryKeyNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub if_exists: bool,
}
