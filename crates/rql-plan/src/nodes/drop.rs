// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		object::{NamespaceId, TableId, ViewId},
		routine::{HandlerId, ProcedureId, TestId},
	},
	namespace::Namespace,
	relationship::RelationshipObject,
};
use reifydb_value::{
	fragment::Fragment,
	value::{dictionary::DictionaryId, sumtype::SumTypeId},
};

#[derive(Debug, Clone)]
pub struct DropSourceNode {
	pub if_exists: bool,
	pub namespace: Namespace,
	pub name: Fragment,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropDurableSubscriptionNode {
	pub if_exists: bool,
	pub namespace: Namespace,
	pub subscription: Fragment,
}

#[derive(Debug, Clone)]
pub struct DropWindowedViewGroupNode {
	pub if_exists: bool,
	pub namespace: Namespace,
	pub group: Fragment,
}

#[derive(Debug, Clone)]
pub struct DropSinkNode {
	pub if_exists: bool,
	pub namespace: Namespace,
	pub name: Fragment,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropBindingNode {
	pub namespace: Namespace,
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropRelationshipNode {
	pub namespace: NamespaceId,
	pub source: RelationshipObject,
	pub name: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropPrimaryKeyNode {
	pub namespace: Namespace,
	pub table: Fragment,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropProcedureNode {
	pub namespace_name: Fragment,
	pub procedure_name: Fragment,
	pub procedure_id: Option<ProcedureId>,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropHandlerNode {
	pub namespace_name: Fragment,
	pub handler_name: Fragment,
	pub procedure_id: Option<ProcedureId>,
	pub handler_id: Option<HandlerId>,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropTestNode {
	pub namespace_name: Fragment,
	pub test_name: Fragment,
	pub test_id: Option<TestId>,
	pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropNamespaceNode {
	pub namespace_name: Fragment,
	pub namespace_id: Option<NamespaceId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropTableNode {
	pub namespace_name: Fragment,
	pub table_name: Fragment,
	pub table_id: Option<TableId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropViewNode {
	pub namespace_name: Fragment,
	pub view_name: Fragment,
	pub view_id: Option<ViewId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropRingBufferNode {
	pub namespace_name: Fragment,
	pub ringbuffer_name: Fragment,
	pub ringbuffer_id: Option<RingBufferId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropQueueNode {
	pub namespace_name: Fragment,
	pub queue_name: Fragment,
	pub queue_id: Option<QueueId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropDictionaryNode {
	pub namespace_name: Fragment,
	pub dictionary_name: Fragment,
	pub dictionary_id: Option<DictionaryId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropSumTypeNode {
	pub namespace_name: Fragment,
	pub sumtype_name: Fragment,
	pub sumtype_id: Option<SumTypeId>,
	pub if_exists: bool,
	pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct DropSeriesNode {
	pub namespace_name: Fragment,
	pub series_name: Fragment,
	pub series_id: Option<SeriesId>,
	pub if_exists: bool,
	pub cascade: bool,
}
