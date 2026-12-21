// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;

use super::*;

#[test]
fn a_queue_view_stores_its_rows_under_its_queue_and_every_other_view_under_itself() {
	let queue_view = View::Queue(QueueView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "q".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		queue: QueueId(2),
		sort: vec![],
	});
	assert_eq!(queue_view.storage_id(), StorageId::Queue(QueueId(2)));
	assert_eq!(queue_view.id(), ViewId(1), "the view keeps its own identity in the catalog");
	assert_eq!(queue_view.storage_kind(), ViewStorageKind::Queue);
	assert_eq!(ViewStorageKind::Queue.row_family(), RowFamily::Queue);

	let table_view = View::Table(TableView {
		id: ViewId(3),
		namespace: NamespaceId(1),
		name: "t".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		sort: vec![],
	});
	assert_eq!(table_view.storage_id(), StorageId::View(ViewId(3)));
}
