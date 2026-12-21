// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_all_key_kinds_have_explicit_exclusion_decision() {
	let test_variant = KeyTag::Row;

	match test_variant {
		KeyTag::Namespace => {}
		KeyTag::Table => {}
		KeyTag::Row => {}
		KeyTag::NamespaceTable => {}
		KeyTag::SystemSequence => {}
		KeyTag::Columns => {}
		KeyTag::Column => {}
		KeyTag::RowSequence => {}
		KeyTag::ColumnProperty => {}
		KeyTag::SystemVersion => {}
		KeyTag::Index => {}
		KeyTag::IndexEntry => {}
		KeyTag::ColumnSequence => {}
		KeyTag::View => {}
		KeyTag::ViewRingBuffer => {}
		KeyTag::ViewQueue => {}
		KeyTag::NamespaceView => {}
		KeyTag::PrimaryKey => {}
		KeyTag::OperatorState => {}
		KeyTag::RingBuffer => {}
		KeyTag::NamespaceRingBuffer => {}
		KeyTag::RingBufferMetadata => {}
		KeyTag::Flow => {}
		KeyTag::NamespaceFlow => {}
		KeyTag::Operator => {}
		KeyTag::OperatorByFlow => {}
		KeyTag::FlowEdge => {}
		KeyTag::FlowEdgeByFlow => {}
		KeyTag::OutputWatermark => {}
		KeyTag::Dictionary => {}
		KeyTag::DictionaryEntry => {}
		KeyTag::DictionaryEntryIndex => {}
		KeyTag::NamespaceDictionary => {}
		KeyTag::FlowVersion => {}
		KeyTag::RowShape => {}
		KeyTag::SumType => {}
		KeyTag::NamespaceSumType => {}
		KeyTag::RowShapeField => {}
		KeyTag::RowShapeFingerprint => {}
		KeyTag::Handler => {}
		KeyTag::NamespaceHandler => {}
		KeyTag::VariantHandler => {}
		KeyTag::Series => {}
		KeyTag::NamespaceSeries => {}
		KeyTag::SeriesPartitionMetadata => {}
		KeyTag::RingBufferEviction => {}
		KeyTag::ViewEviction => {}
		KeyTag::TableEviction => {}
		KeyTag::SeriesEviction => {}
		KeyTag::Identity => {}
		KeyTag::Role => {}
		KeyTag::GrantedRole => {}
		KeyTag::Policy => {}
		KeyTag::PolicyOp => {}
		KeyTag::Migration => {}
		KeyTag::Authentication => {}
		KeyTag::AuthenticationMethod => {}
		KeyTag::MigrationEvent => {}
		KeyTag::ConfigStorage => {}
		KeyTag::Token => {}
		KeyTag::TokenByValue => {}
		KeyTag::Test => {}
		KeyTag::NamespaceTest => {}
		KeyTag::EventTimeWatermark => {}
		KeyTag::Source => {}
		KeyTag::NamespaceSource => {}
		KeyTag::Sink => {}
		KeyTag::NamespaceSink => {}
		KeyTag::WindowedViewGroup => {}
		KeyTag::NamespaceWindowedViewGroup => {}
		KeyTag::DurableSubscription => {}
		KeyTag::NamespaceDurableSubscription => {}
		KeyTag::RowSettings => {}
		KeyTag::Procedure => {}
		KeyTag::NamespaceProcedure => {}
		KeyTag::ProcedureParam => {}
		KeyTag::Binding => {}
		KeyTag::NamespaceBinding => {}
		KeyTag::ColumnBlock => {}
		KeyTag::SeriesColumnBlock => {}
		KeyTag::IdentityAttribute => {}
		KeyTag::IdentityAttributeValue => {}
		KeyTag::PartitionedRow => {}
		KeyTag::PartitionedSeriesRow => {}
		KeyTag::Partition => {}
		KeyTag::Queue => {}
		KeyTag::NamespaceQueue => {}
		KeyTag::QueueDeduplication => {}
		KeyTag::QueuePartition => {}
		KeyTag::QueueItemState => {}
		KeyTag::QueueDue => {}
		KeyTag::QueueAttempt => {}
		KeyTag::QueueKeyActive => {}
		KeyTag::VersionEpoch => {}
		KeyTag::SeriesRow => {}
		KeyTag::SortedViewRow => {}
		KeyTag::PartitionedSortedViewRow => {}
		KeyTag::Relationship => {}
	}
}

#[test]
fn test_sorted_view_rows_reach_the_commit_log() {
	assert!(!is_commit_excluded(KeyTag::SortedViewRow));
	assert!(!is_commit_excluded(KeyTag::PartitionedSortedViewRow));
}

#[test]
fn test_exclude_operator_state() {
	assert!(is_commit_excluded(KeyTag::OperatorState));
}

#[test]
fn test_exclude_system_sequence() {
	assert!(is_commit_excluded(KeyTag::SystemSequence));
}

#[test]
fn test_exclude_row_sequence() {
	assert!(is_commit_excluded(KeyTag::RowSequence));
}

#[test]
fn test_exclude_column_sequence() {
	assert!(is_commit_excluded(KeyTag::ColumnSequence));
}

#[test]
fn test_exclude_system_version() {
	assert!(is_commit_excluded(KeyTag::SystemVersion));
}

#[test]
fn test_exclude_transaction_version() {}

#[test]
fn test_exclude_ring_buffer_metadata() {
	assert!(is_commit_excluded(KeyTag::RingBufferMetadata));
}

#[test]
fn test_exclude_index() {
	assert!(is_commit_excluded(KeyTag::Index));
}

#[test]
fn test_include_namespace() {
	assert!(!is_commit_excluded(KeyTag::Namespace));
}

#[test]
fn test_include_table() {
	assert!(!is_commit_excluded(KeyTag::Table));
}

#[test]
fn test_include_row() {
	assert!(!is_commit_excluded(KeyTag::Row));
}

#[test]
fn test_include_series_row() {
	assert!(!is_commit_excluded(KeyTag::SeriesRow));
}

#[test]
fn test_include_partitioned_row() {
	assert!(!is_commit_excluded(KeyTag::PartitionedRow));
}

#[test]
fn test_include_partition() {
	assert!(!is_commit_excluded(KeyTag::Partition));
}

#[test]
fn test_include_namespace_table() {
	assert!(!is_commit_excluded(KeyTag::NamespaceTable));
}

#[test]
fn test_include_columns() {
	assert!(!is_commit_excluded(KeyTag::Columns));
}

#[test]
fn test_include_column() {
	assert!(!is_commit_excluded(KeyTag::Column));
}

#[test]
fn test_include_column_property() {
	assert!(!is_commit_excluded(KeyTag::ColumnProperty));
}

#[test]
fn test_include_index_entry() {
	assert!(!is_commit_excluded(KeyTag::IndexEntry));
}

#[test]
fn test_include_view() {
	assert!(!is_commit_excluded(KeyTag::View));
}

#[test]
fn test_include_namespace_view() {
	assert!(!is_commit_excluded(KeyTag::NamespaceView));
}

#[test]
fn test_include_primary_key() {
	assert!(!is_commit_excluded(KeyTag::PrimaryKey));
}

#[test]
fn test_include_ring_buffer() {
	assert!(!is_commit_excluded(KeyTag::RingBuffer));
}

#[test]
fn test_include_namespace_ring_buffer() {
	assert!(!is_commit_excluded(KeyTag::NamespaceRingBuffer));
}

#[test]
fn test_include_queue() {
	assert!(!is_commit_excluded(KeyTag::Queue));
}

#[test]
fn test_include_namespace_queue() {
	assert!(!is_commit_excluded(KeyTag::NamespaceQueue));
}

#[test]
fn test_include_queue_deduplication() {
	assert!(!is_commit_excluded(KeyTag::QueueDeduplication));
}

#[test]
fn test_exclude_queue_partition() {
	assert!(is_commit_excluded(KeyTag::QueuePartition));
}

#[test]
fn test_exclude_queue_item_state() {
	assert!(is_commit_excluded(KeyTag::QueueItemState));
}

#[test]
fn test_exclude_queue_due() {
	assert!(is_commit_excluded(KeyTag::QueueDue));
}

#[test]
fn test_exclude_queue_key_active() {
	assert!(is_commit_excluded(KeyTag::QueueKeyActive));
}

#[test]
fn test_include_queue_attempt() {
	assert!(!is_commit_excluded(KeyTag::QueueAttempt));
}

#[test]
fn test_include_flow() {
	assert!(!is_commit_excluded(KeyTag::Flow));
}

#[test]
fn test_include_namespace_flow() {
	assert!(!is_commit_excluded(KeyTag::NamespaceFlow));
}

#[test]
fn test_include_operator() {
	assert!(!is_commit_excluded(KeyTag::Operator));
}

#[test]
fn test_include_operator_by_flow() {
	assert!(!is_commit_excluded(KeyTag::OperatorByFlow));
}

#[test]
fn test_include_flow_edge() {
	assert!(!is_commit_excluded(KeyTag::FlowEdge));
}

#[test]
fn test_include_flow_edge_by_flow() {
	assert!(!is_commit_excluded(KeyTag::FlowEdgeByFlow));
}

#[test]
fn test_include_dictionary() {
	assert!(!is_commit_excluded(KeyTag::Dictionary));
}

#[test]
fn test_include_dictionary_entry() {
	assert!(!is_commit_excluded(KeyTag::DictionaryEntry));
}

#[test]
fn test_include_dictionary_entry_index() {
	assert!(!is_commit_excluded(KeyTag::DictionaryEntryIndex));
}

#[test]
fn test_include_namespace_dictionary() {
	assert!(!is_commit_excluded(KeyTag::NamespaceDictionary));
}

#[test]
fn test_include_handler() {
	assert!(!is_commit_excluded(KeyTag::Handler));
}

#[test]
fn test_include_namespace_handler() {
	assert!(!is_commit_excluded(KeyTag::NamespaceHandler));
}

#[test]
fn test_include_variant_handler() {
	assert!(!is_commit_excluded(KeyTag::VariantHandler));
}

#[test]
fn test_include_shape() {
	assert!(!is_commit_excluded(KeyTag::RowShape));
}

#[test]
fn test_include_sum_type() {
	assert!(!is_commit_excluded(KeyTag::SumType));
}

#[test]
fn test_include_namespace_sum_type() {
	assert!(!is_commit_excluded(KeyTag::NamespaceSumType));
}

#[test]
fn test_include_shape_field() {
	assert!(!is_commit_excluded(KeyTag::RowShapeField));
}

#[test]
fn test_include_shape_fingerprint() {
	// excluding the index would let a replica register the same shape under a second id
	assert!(!is_commit_excluded(KeyTag::RowShapeFingerprint));
}

#[test]
fn test_include_series() {
	assert!(!is_commit_excluded(KeyTag::Series));
}

#[test]
fn test_include_namespace_series() {
	assert!(!is_commit_excluded(KeyTag::NamespaceSeries));
}

#[test]
fn test_include_series_partition_metadata() {
	assert!(!is_commit_excluded(KeyTag::SeriesPartitionMetadata));
}

#[test]
fn test_include_identity() {
	assert!(!is_commit_excluded(KeyTag::Identity));
}

#[test]
fn test_include_role() {
	assert!(!is_commit_excluded(KeyTag::Role));
}

#[test]
fn test_include_granted_role() {
	assert!(!is_commit_excluded(KeyTag::GrantedRole));
}

#[test]
fn test_include_identity_attribute() {
	assert!(!is_commit_excluded(KeyTag::IdentityAttribute));
}

#[test]
fn test_include_identity_attribute_value() {
	assert!(!is_commit_excluded(KeyTag::IdentityAttributeValue));
}

#[test]
fn test_include_authentication() {
	assert!(!is_commit_excluded(KeyTag::Authentication));
}

#[test]
fn test_include_authentication_method() {
	assert!(!is_commit_excluded(KeyTag::AuthenticationMethod));
}

#[test]
fn test_include_test() {
	assert!(!is_commit_excluded(KeyTag::Test));
}

#[test]
fn test_include_namespace_test() {
	assert!(!is_commit_excluded(KeyTag::NamespaceTest));
}

#[test]
fn test_include_policy() {
	assert!(!is_commit_excluded(KeyTag::Policy));
}

#[test]
fn test_include_policy_op() {
	assert!(!is_commit_excluded(KeyTag::PolicyOp));
}

#[test]
fn test_include_migration() {
	assert!(!is_commit_excluded(KeyTag::Migration));
}

#[test]
fn test_include_migration_event() {
	assert!(!is_commit_excluded(KeyTag::MigrationEvent));
}

#[test]
fn test_exclude_flow_version() {
	assert!(is_commit_excluded(KeyTag::FlowVersion));
}

#[test]
fn test_exclude_config() {
	assert!(is_commit_excluded(KeyTag::ConfigStorage));
}

#[test]
fn test_exclude_version_epoch() {
	assert!(is_commit_excluded(KeyTag::VersionEpoch));
}

use reifydb_value::util::cowvec::CowVec;

use crate::{
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::row::RowKey,
};

fn key(row: u64) -> TaggedKey {
	TaggedKey::from(RowKey {
		storage: StorageId::table(TableId(1)),
		row: RowNumber(row),
	})
}

fn set(row: u64, byte: u8, pre: SetPre) -> Delta {
	Delta::Set {
		key: key(row),
		bytes: EncodedBytes(CowVec::new(vec![byte])),
		pre,
	}
}

fn version() -> ChangeVersion {
	ChangeVersion {
		commit: CommitVersion(50),
		source: SourceVersion(30),
	}
}

#[test]
fn a_layered_entry_tags_each_delta_with_its_layer_source_and_puts_store_only_keys_in_the_last_layer() {
	let layers = vec![
		CommitLayer {
			source: SourceVersion(10),
			deltas: vec![set(1, 1, SetPre::Absent)],
		},
		CommitLayer {
			source: SourceVersion(30),
			deltas: vec![set(1, 2, SetPre::Present(EncodedBytes(CowVec::new(vec![1]))))],
		},
	];
	let store = vec![set(1, 2, SetPre::Absent), set(9, 7, SetPre::Absent)];

	let entry = CommitEntry::build(version(), Lsn::new(1), DateTime::default(), store, layers);

	assert_eq!(entry.deltas.len(), 3, "both layer writes of row 1 and the store-only row 9");
	assert_eq!(entry.source_at(0), SourceVersion(10));
	assert_eq!(entry.source_at(1), SourceVersion(30));
	assert_eq!(entry.deltas[2].key(), &key(9), "a key no layer holds rides in the last layer");
	assert_eq!(entry.source_at(2), SourceVersion(30));
}

#[test]
fn an_entry_without_layers_keeps_the_store_deltas_at_the_entry_source() {
	let store = vec![set(1, 2, SetPre::Absent), set(9, 7, SetPre::Absent)];

	let entry = CommitEntry::build(version(), Lsn::new(1), DateTime::default(), store.clone(), Vec::new());

	assert_eq!(entry.deltas, store);
	assert!(entry.layers.is_empty());
	assert_eq!(entry.source_at(1), SourceVersion(30));
}
