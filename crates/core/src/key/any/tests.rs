// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, cmp::Ordering};

use reifydb_codec::{key::encoded::EncodedKey, row::shape::id::RowShapeId};
use reifydb_runtime::version_epoch::EpochSeconds;
use reifydb_value::{
	util::hash::xxh3_64,
	value::{
		datetime::DateTime, dictionary::DictionaryId, identity::IdentityId, partition::Partition,
		row_number::RowNumber, sumtype::SumTypeId,
	},
};
use smallvec::SmallVec;

use super::TaggedKey;
use crate::{
	interface::catalog::{
		config::ConfigKey,
		flow::{FlowEdgeId, FlowId, OperatorId},
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::{ColumnBlockId, ColumnId, ColumnPropertyId},
			connector::{BindingId, SinkId, SourceId},
			index::{IndexId, PrimaryKeyId, SequenceId},
			object::{NamespaceId, RelationshipId, TableId, ViewId, WindowedViewGroupId},
			routine::{HandlerId, MigrationEventId, MigrationId, ProcedureId, TestId},
		},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::field::{Field, KeyFields, RawEncoding},
		bound::{OwnedField, TaggedKeyBound},
		catalog::{
			dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
			handler::{BindingKey, HandlerKey, TestKey, VariantHandlerKey},
			index::{IndexEntryKey, IndexKey, PrimaryKeyKey},
			object::{
				ColumnPropertyKey, RelationshipKey, SinkKey, SourceKey, SumTypeKey, TableKey, ViewKey,
				WindowedViewGroupKey,
			},
		},
		column::{ColumnBlockKey, ColumnKey, ColumnSequenceKey, ColumnsKey, SeriesColumnBlockKey},
		config::ConfigStorageKey,
		event_time_watermark::EventTimeWatermarkKey,
		flow::{FlowEdgeByFlowKey, FlowEdgeKey, FlowKey, FlowVersionKey},
		identity::{
			AuthenticationKey, AuthenticationMethodKey, GrantedRoleKey, IdentityAttributeKey,
			IdentityAttributeValueKey, IdentityKey, PolicyKey, PolicyOpKey, RoleKey, TokenByValueKey,
			TokenKey,
		},
		namespace::{
			NamespaceBindingKey, NamespaceDictionaryKey, NamespaceFlowKey, NamespaceHandlerKey,
			NamespaceKey, NamespaceProcedureKey, NamespaceQueueKey, NamespaceRingBufferKey,
			NamespaceSeriesKey, NamespaceSinkKey, NamespaceSourceKey, NamespaceSumTypeKey,
			NamespaceTableKey, NamespaceTestKey, NamespaceViewKey, NamespaceWindowedViewGroupKey,
		},
		operator::{
			key::{OperatorByFlowKey, OperatorKey},
			state::{KeyspaceId, OperatorStateKey, group::GroupId},
		},
		output_watermark::OutputWatermarkKey,
		partition::PartitionKey,
		procedure::{ProcedureKey, ProcedureParamKey},
		queue::{
			QueueAttemptKey, QueueDeduplicationKey, QueueDueKey, QueueItemStateKey, QueueKey,
			QueueKeyActiveKey, QueuePartitionKey,
		},
		ringbuffer::{RingBufferKey, RingBufferMetadataKey, ViewEvictionKey},
		row::{
			RowKey,
			meta::{RowSequenceKey, RowSettingsKey, RowShapeFieldKey, RowShapeKey},
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesKey, SeriesPartitionMetadataKey, SeriesRowKey, partitioned::PartitionedSeriesRowKey},
		sort_run::SortRun,
		system::{
			MigrationEventKey, MigrationKey, SystemSequenceKey, SystemVersion, SystemVersionKey,
			VersionEpochKey,
		},
		tag::KeyTag,
	},
	value::index::encoded::EncodedIndexKey,
};

fn probe<K>(key: K) -> (TaggedKey, EncodedKey)
where
	TaggedKey: From<K>,
{
	let key = TaggedKey::from(key);
	let encoded = key.encode();
	(key, encoded)
}

fn probe_encodable<K>(key: K) -> (TaggedKey, EncodedKey)
where
	TaggedKey: From<K>,
{
	let key = TaggedKey::from(key);
	let encoded = key.encode();
	(key, encoded)
}

fn assert_ascending(probes: &[(TaggedKey, EncodedKey)]) {
	for pair in probes.windows(2) {
		let (left, left_bytes) = &pair[0];
		let (right, right_bytes) = &pair[1];
		assert_eq!(left.cmp(right), Ordering::Less, "{left:?} must sort before {right:?}");
		assert!(left_bytes < right_bytes, "{left:?} must encode before {right:?}");
	}
}

fn dictionary_entry(dictionary: u64, hash: u8) -> DictionaryEntryKey {
	DictionaryEntryKey {
		dictionary: DictionaryId(dictionary),
		hash: [hash; 16],
	}
}

fn series_row(variant_tag: Option<u8>) -> SeriesRowKey {
	SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(1)),
		variant_tag,
		key: 0,
		sequence: 0,
	}
}

#[test]
fn test_cross_kind_order_reverses_the_discriminant() {
	let mut probes = [
		probe(NamespaceKey {
			namespace: NamespaceId(1),
		}),
		probe(RowKey {
			storage: StorageId::table(TableId::persistent(1)),
			row: RowNumber(1),
		}),
		probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8]), RowNumber(1))),
		probe(PartitionedSortedViewRowKey::new(
			StorageId::view(1),
			Partition::from_encoded(&[1]),
			SortRun::new([0x10u8]),
			RowNumber(1),
		)),
	];
	probes.sort_by(|left, right| left.0.cmp(&right.0));

	let encoded: Vec<EncodedKey> = probes.iter().map(|(_, bytes)| bytes.clone()).collect();
	let mut expected = encoded.clone();
	expected.sort();
	assert_eq!(encoded, expected);

	assert_eq!(probes.first().unwrap().0.kind(), KeyTag::PartitionedSortedViewRow);
	assert_eq!(probes.last().unwrap().0.kind(), KeyTag::Namespace);
}

#[test]
fn test_object_id_tag_ascends_while_its_id_descends() {
	assert_ascending(&[
		probe(ColumnKey {
			object: ObjectId::table(TableId::persistent(2)),
			column: ColumnId(1),
		}),
		probe(ColumnKey {
			object: ObjectId::table(TableId::persistent(1)),
			column: ColumnId(1),
		}),
		probe(ColumnKey {
			object: ObjectId::view(2),
			column: ColumnId(1),
		}),
		probe(ColumnKey {
			object: ObjectId::view(1),
			column: ColumnId(1),
		}),
	]);
}

#[test]
fn test_series_row_variant_tag_polarity() {
	assert_ascending(&[probe(series_row(Some(2))), probe(series_row(Some(1))), probe(series_row(None))]);
}

#[test]
fn test_partitioned_series_row_variant_tag_polarity() {
	let partitioned = |variant_tag| PartitionedSeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(1)),
		partition: Partition::from_encoded(&[1]),
		variant_tag,
		key: 0,
		sequence: 0,
	};
	assert_ascending(&[probe(partitioned(Some(2))), probe(partitioned(Some(1))), probe(partitioned(None))]);
}

#[test]
fn test_config_key_sorts_by_its_rendered_name_not_its_discriminant() {
	assert_ascending(&[
		probe_encodable(ConfigStorageKey::new(ConfigKey::QueryRowBatchSize)),
		probe_encodable(ConfigStorageKey::new(ConfigKey::OracleWindowSize)),
	]);
}

#[test]
fn test_dictionary_entry_hash_sorts_ascending() {
	assert_ascending(&[
		probe(dictionary_entry(2, 0xFF)),
		probe(dictionary_entry(1, 0x00)),
		probe(dictionary_entry(1, 0x01)),
	]);
}

#[test]
fn test_index_and_index_entry_encode_the_index_id_differently() {
	assert_ascending(&[
		probe(IndexKey {
			object: ObjectId::table(TableId::persistent(1)),
			index: IndexId::primary(PrimaryKeyId(2)),
		}),
		probe(IndexKey {
			object: ObjectId::table(TableId::persistent(1)),
			index: IndexId::primary(PrimaryKeyId(1)),
		}),
	]);
	assert_ascending(&[
		probe_encodable(IndexEntryKey::new(
			ObjectId::table(TableId::persistent(1)),
			IndexId::primary(PrimaryKeyId(1)),
			EncodedIndexKey::new([0x01u8]),
		)),
		probe_encodable(IndexEntryKey::new(
			ObjectId::table(TableId::persistent(1)),
			IndexId::primary(PrimaryKeyId(1)),
			EncodedIndexKey::new([0x02u8]),
		)),
	]);
}

#[test]
fn test_operator_state_suffix_sorts_ascending_under_descending_fields() {
	assert_ascending(&[
		probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(2), [0x01u8])),
		probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(2), [0x02u8])),
		probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(1), [0x00u8])),
	]);
}

fn probes() -> Vec<(TaggedKey, EncodedKey)> {
	vec![
		probe(NamespaceKey {
			namespace: NamespaceId(1),
		}),
		probe(NamespaceKey {
			namespace: NamespaceId(2),
		}),
		probe(RowKey {
			storage: StorageId::table(TableId::persistent(1)),
			row: RowNumber(1),
		}),
		probe(RowKey {
			storage: StorageId::table(TableId::persistent(1)),
			row: RowNumber(2),
		}),
		probe(RowKey {
			storage: StorageId::view(1),
			row: RowNumber(1),
		}),
		probe(ColumnKey {
			object: ObjectId::table(TableId::persistent(1)),
			column: ColumnId(1),
		}),
		probe(ColumnKey {
			object: ObjectId::queue(1),
			column: ColumnId(1),
		}),
		probe(IndexKey {
			object: ObjectId::table(TableId::persistent(1)),
			index: IndexId::primary(PrimaryKeyId(1)),
		}),
		probe_encodable(IndexEntryKey::new(
			ObjectId::table(TableId::persistent(1)),
			IndexId::primary(PrimaryKeyId(1)),
			EncodedIndexKey::new([0x01u8]),
		)),
		probe_encodable(IndexEntryKey::new(
			ObjectId::table(TableId::persistent(1)),
			IndexId::primary(PrimaryKeyId(1)),
			EncodedIndexKey::new([0x01u8, 0x02]),
		)),
		probe(dictionary_entry(1, 0x00)),
		probe(dictionary_entry(1, 0xFF)),
		probe(dictionary_entry(2, 0x00)),
		probe_encodable(DictionaryEntryIndexKey::new(DictionaryId(1), 1)),
		probe_encodable(DictionaryEntryIndexKey::new(DictionaryId(1), 1 << 20)),
		probe_encodable(DictionaryEntryIndexKey::new(DictionaryId(1), u128::from(u64::MAX) + 5)),
		probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(1), [0x00u8])),
		probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::MAX, KeyspaceId(1), [0x00u8])),
		probe_encodable(ConfigStorageKey::new(ConfigKey::OracleWindowSize)),
		probe_encodable(ConfigStorageKey::new(ConfigKey::QueryRowBatchSize)),
		probe(series_row(Some(0))),
		probe(series_row(Some(7))),
		probe(series_row(None)),
		probe(QueueDueKey {
			queue: QueueId(1),
			partition: Partition::from_encoded(&[0]),
			due: DateTime::from_order(1),
			row: RowNumber(1),
		}),
		probe(QueueDueKey {
			queue: QueueId(1),
			partition: Partition::from_encoded(&[0]),
			due: DateTime::from_order(2),
			row: RowNumber(1),
		}),
		probe_encodable(QueueDeduplicationKey::new(QueueId(1), [0x01u8])),
		probe_encodable(QueueDeduplicationKey::new(QueueId(1), [0x01u8, 0x02])),
		probe_encodable(RingBufferMetadataKey::new(StorageId::ringbuffer(RingBufferId::persistent(1)))),
		probe_encodable(RingBufferMetadataKey::of(
			StorageId::ringbuffer(RingBufferId::persistent(1)),
			Some(Partition::from_encoded(&[1])),
		)),
		probe_encodable(RingBufferMetadataKey::of(
			StorageId::ringbuffer(RingBufferId::persistent(1)),
			Some(Partition::from_encoded(&[2])),
		)),
		probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8]), RowNumber(1))),
		probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8]), RowNumber(2))),
		probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x20u8]), RowNumber(1))),
		probe(PartitionedSortedViewRowKey::new(
			StorageId::view(1),
			Partition::from_encoded(&[1]),
			SortRun::new([0x10u8]),
			RowNumber(1),
		)),
		probe(PartitionedSortedViewRowKey::new(
			StorageId::view(1),
			Partition::from_encoded(&[2]),
			SortRun::new([0x10u8]),
			RowNumber(1),
		)),
		probe(SystemVersionKey {
			version: SystemVersion::Storage,
		}),
		probe(TableKey {
			table: TableId::persistent(1),
		}),
	]
}

#[test]
fn test_ord_agrees_with_encoded_order_for_every_pair() {
	let probes = probes();
	for (left, left_bytes) in &probes {
		for (right, right_bytes) in &probes {
			assert_eq!(left.cmp(right), left_bytes.cmp(right_bytes), "{left:?} vs {right:?}");
		}
	}
}
fn assert_projection_matches_bytes(samples: Vec<(TaggedKey, EncodedKey)>, label: &str) {
	assert!(samples.len() >= 2, "{label} needs at least two samples to exercise a direction");
	for (left, left_bytes) in &samples {
		for (right, right_bytes) in &samples {
			let projected = (right.kind() as u8)
				.cmp(&(left.kind() as u8))
				.then_with(|| left.fields().cmp(&right.fields()));
			assert_eq!(
				projected,
				left_bytes.cmp(right_bytes),
				"{label}: kind and fields() disagree with encoded byte order\n  a = \
				 {left:?}\n  b = {right:?}\n  a bytes = {:?}\n  b bytes = {:?}",
				left_bytes.as_slice(),
				right_bytes.as_slice()
			);
		}
	}
}

fn encode_via_fields(key: &TaggedKey) -> EncodedKey {
	let mut out = vec![!(key.kind() as u8)];
	for field in key.fields().iter() {
		field.encode(&mut out);
	}
	EncodedKey::new(out)
}

#[test]
fn every_projection_replays_the_exact_bytes_its_encoder_wrote() {
	let probes = all_probes();
	assert!(probes.len() >= 80, "the byte replay is only worth running over every key type");
	for (key, encoded) in probes {
		assert_eq!(encode_via_fields(&key), encoded, "{key:?}");
	}
}

#[test]
fn every_hand_written_key_projects_to_the_order_its_encoder_produces() {
	assert_projection_matches_bytes(
		vec![
			probe(BindingKey {
				binding: BindingId(1),
			}),
			probe(BindingKey {
				binding: BindingId(2),
			}),
		],
		"BindingKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(ProcedureKey {
				procedure: ProcedureId::persistent(1),
			}),
			probe(ProcedureKey {
				procedure: ProcedureId::persistent(2),
			}),
		],
		"ProcedureKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(ProcedureParamKey {
				procedure: ProcedureId::persistent(1),
				param_index: 1,
			}),
			probe(ProcedureParamKey {
				procedure: ProcedureId::persistent(1),
				param_index: 2,
			}),
			probe(ProcedureParamKey {
				procedure: ProcedureId::persistent(2),
				param_index: 1,
			}),
		],
		"ProcedureParamKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(SinkKey {
				sink: SinkId(1),
			}),
			probe(SinkKey {
				sink: SinkId(2),
			}),
		],
		"SinkKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(WindowedViewGroupKey {
				windowed_view_group: WindowedViewGroupId(1),
			}),
			probe(WindowedViewGroupKey {
				windowed_view_group: WindowedViewGroupId(2),
			}),
		],
		"WindowedViewGroupKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(SourceKey {
				source: SourceId(1),
			}),
			probe(SourceKey {
				source: SourceId(2),
			}),
		],
		"SourceKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(ViewKey {
				view: ViewId(1),
			}),
			probe(ViewKey {
				view: ViewId(2),
			}),
		],
		"ViewKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(SumTypeKey {
				sumtype: SumTypeId(1),
			}),
			probe(SumTypeKey {
				sumtype: SumTypeId(2),
			}),
		],
		"SumTypeKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(DictionaryEntryIndexKey {
				dictionary: DictionaryId(1),
				id: 1,
			}),
			probe_encodable(DictionaryEntryIndexKey {
				dictionary: DictionaryId(1),
				id: u128::from(u64::MAX) + 1,
			}),
			probe_encodable(DictionaryEntryIndexKey {
				dictionary: DictionaryId(2),
				id: 1,
			}),
		],
		"DictionaryEntryIndexKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(IndexEntryKey::new(
				ObjectId::table(TableId::persistent(1)),
				IndexId::primary(PrimaryKeyId(1)),
				EncodedIndexKey::new([0x01u8]),
			)),
			probe_encodable(IndexEntryKey::new(
				ObjectId::table(TableId::persistent(1)),
				IndexId::primary(PrimaryKeyId(1)),
				EncodedIndexKey::new([0x02u8]),
			)),
			probe_encodable(IndexEntryKey::new(
				ObjectId::table(TableId::persistent(1)),
				IndexId::primary(PrimaryKeyId(2)),
				EncodedIndexKey::new([0x01u8]),
			)),
			probe_encodable(IndexEntryKey::new(
				ObjectId::view(1),
				IndexId::primary(PrimaryKeyId(1)),
				EncodedIndexKey::new([0x01u8]),
			)),
		],
		"IndexEntryKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(ConfigStorageKey::new(ConfigKey::QueryRowBatchSize)),
			probe_encodable(ConfigStorageKey::new(ConfigKey::OracleWindowSize)),
		],
		"ConfigStorageKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(QueueDeduplicationKey::new(QueueId(1), [0x01u8])),
			probe_encodable(QueueDeduplicationKey::new(QueueId(1), [0x02u8])),
			probe_encodable(QueueDeduplicationKey::new(QueueId(1), [0x01u8, 0x00])),
			probe_encodable(QueueDeduplicationKey::new(QueueId(2), [0x01u8])),
		],
		"QueueDeduplicationKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(1), [0x01u8])),
			probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(1), [0x02u8])),
			probe_encodable(OperatorStateKey::new(OperatorId(1), GroupId::ROOT, KeyspaceId(2), [0x01u8])),
			probe_encodable(OperatorStateKey::new(
				OperatorId(1),
				GroupId::from_bytes([0x01u8; 24]),
				KeyspaceId(1),
				[0x01u8],
			)),
			probe_encodable(OperatorStateKey::new(OperatorId(2), GroupId::ROOT, KeyspaceId(1), [0x01u8])),
		],
		"OperatorStateKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe_encodable(RingBufferMetadataKey::of(
				StorageId::ringbuffer(RingBufferId::persistent(1)),
				Some(Partition::from_encoded(&[1])),
			)),
			probe_encodable(RingBufferMetadataKey::of(
				StorageId::ringbuffer(RingBufferId::persistent(1)),
				Some(Partition::from_encoded(&[2])),
			)),
			probe_encodable(RingBufferMetadataKey::of(
				StorageId::ringbuffer(RingBufferId::persistent(2)),
				Some(Partition::from_encoded(&[1])),
			)),
		],
		"RingBufferMetadataKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8]), RowNumber(1))),
			probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8]), RowNumber(2))),
			probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x20u8]), RowNumber(1))),
			probe(SortedViewRowKey::new(StorageId::view(1), SortRun::new([0x10u8, 0x00]), RowNumber(1))),
			probe(SortedViewRowKey::new(StorageId::view(2), SortRun::new([0x10u8]), RowNumber(1))),
		],
		"SortedViewRowKey",
	);
	assert_projection_matches_bytes(
		vec![
			probe(PartitionedSortedViewRowKey::new(
				StorageId::view(1),
				Partition::from_encoded(&[1]),
				SortRun::new([0x10u8]),
				RowNumber(1),
			)),
			probe(PartitionedSortedViewRowKey::new(
				StorageId::view(1),
				Partition::from_encoded(&[1]),
				SortRun::new([0x10u8]),
				RowNumber(2),
			)),
			probe(PartitionedSortedViewRowKey::new(
				StorageId::view(1),
				Partition::from_encoded(&[1]),
				SortRun::new([0x20u8]),
				RowNumber(1),
			)),
			probe(PartitionedSortedViewRowKey::new(
				StorageId::view(1),
				Partition::from_encoded(&[2]),
				SortRun::new([0x10u8]),
				RowNumber(1),
			)),
			probe(PartitionedSortedViewRowKey::new(
				StorageId::view(2),
				Partition::from_encoded(&[1]),
				SortRun::new([0x10u8]),
				RowNumber(1),
			)),
		],
		"PartitionedSortedViewRowKey",
	);
}

fn all_probes() -> Vec<(TaggedKey, EncodedKey)> {
	vec![
		probe(NamespaceKey {
			namespace: NamespaceId(1),
		}),
		probe(TableKey {
			table: TableId::persistent(2),
		}),
		probe(RowKey {
			storage: StorageId::table(TableId::persistent(3)),
			row: RowNumber(4),
		}),
		probe(NamespaceTableKey {
			namespace: NamespaceId(5),
			table: TableId::persistent(6),
		}),
		probe(SystemSequenceKey {
			sequence: SequenceId(7),
		}),
		probe(ColumnsKey {
			column: ColumnId(8),
		}),
		probe(ColumnKey {
			object: ObjectId::view(9),
			column: ColumnId(10),
		}),
		probe(RowSequenceKey {
			storage: StorageId::view(11),
		}),
		probe(ColumnPropertyKey {
			column: ColumnId(12),
			property: ColumnPropertyId(13),
		}),
		probe(SystemVersionKey {
			version: SystemVersion::Storage,
		}),
		probe(IndexKey {
			object: ObjectId::table(TableId::persistent(14)),
			index: IndexId::primary(PrimaryKeyId(15)),
		}),
		probe_encodable(IndexEntryKey::new(
			ObjectId::table(TableId::persistent(16)),
			IndexId::primary(PrimaryKeyId(17)),
			EncodedIndexKey::new([0x01u8, 0x02]),
		)),
		probe(ColumnSequenceKey {
			object: ObjectId::table(TableId::persistent(18)),
			column: ColumnId(19),
		}),
		probe(ViewKey {
			view: ViewId(20),
		}),
		probe(NamespaceViewKey {
			namespace: NamespaceId(21),
			view: ViewId(22),
		}),
		probe(PrimaryKeyKey {
			primary_key: PrimaryKeyId(23),
		}),
		probe_encodable(OperatorStateKey::new(OperatorId(24), GroupId::ROOT, KeyspaceId(2), [0x01u8, 0x02])),
		probe(RingBufferKey {
			ringbuffer: RingBufferId::persistent(25),
		}),
		probe(NamespaceRingBufferKey {
			namespace: NamespaceId(26),
			ringbuffer: RingBufferId::persistent(27),
		}),
		probe_encodable(RingBufferMetadataKey::of(
			StorageId::ringbuffer(RingBufferId::persistent(28)),
			Some(Partition::from_encoded(&[3])),
		)),
		probe(FlowKey {
			flow: FlowId(29),
		}),
		probe(NamespaceFlowKey {
			namespace: NamespaceId(30),
			flow: FlowId(31),
		}),
		probe(OperatorKey {
			operator: OperatorId(32),
		}),
		probe(OperatorByFlowKey {
			flow: FlowId(33),
			operator: OperatorId(34),
		}),
		probe(FlowEdgeKey {
			edge: FlowEdgeId(35),
		}),
		probe(FlowEdgeByFlowKey {
			flow: FlowId(36),
			edge: FlowEdgeId(37),
		}),
		probe(OutputWatermarkKey {
			object: ObjectId::view(38),
		}),
		probe(DictionaryKey {
			dictionary: DictionaryId(39),
		}),
		probe(DictionaryEntryKey {
			dictionary: DictionaryId(40),
			hash: [0x5Au8; 16],
		}),
		probe_encodable(DictionaryEntryIndexKey::new(DictionaryId(41), u128::from(u64::MAX) + 9)),
		probe(NamespaceDictionaryKey {
			namespace: NamespaceId(42),
			dictionary: DictionaryId(43),
		}),
		probe(FlowVersionKey {
			flow: FlowId(45),
		}),
		probe(RowShapeKey {
			id: RowShapeId(46),
		}),
		probe(RowShapeFieldKey {
			shape_id: RowShapeId(47),
			field_index: 48,
		}),
		probe(SumTypeKey {
			sumtype: SumTypeId(49),
		}),
		probe(NamespaceSumTypeKey {
			namespace: NamespaceId(50),
			sumtype: SumTypeId(51),
		}),
		probe(HandlerKey {
			handler: HandlerId(52),
		}),
		probe(NamespaceHandlerKey {
			namespace: NamespaceId(53),
			handler: HandlerId(54),
		}),
		probe(VariantHandlerKey {
			namespace: NamespaceId(55),
			sumtype: SumTypeId(56),
			variant_tag: 57,
			handler: HandlerId(58),
		}),
		probe(SeriesKey {
			series: SeriesId::persistent(59),
		}),
		probe(NamespaceSeriesKey {
			namespace: NamespaceId(60),
			series: SeriesId::persistent(61),
		}),
		probe(SeriesPartitionMetadataKey {
			storage: StorageId::series(SeriesId::persistent(62)),
			partition: Partition::from_encoded(&u128::to_be_bytes(
				0x0000_0001_0000_0002_0000_0003_0000_0004,
			)),
		}),
		probe(IdentityKey {
			identity: IdentityId::anonymous(),
		}),
		probe(RoleKey {
			role: 63,
		}),
		probe(GrantedRoleKey {
			identity: IdentityId::root(),
			role: 64,
		}),
		probe(PolicyKey {
			policy: 65,
		}),
		probe(PolicyOpKey {
			policy: 66,
			op_index: 67,
		}),
		probe(MigrationKey {
			migration: MigrationId(68),
		}),
		probe(MigrationEventKey {
			event: MigrationEventId(69),
		}),
		probe(AuthenticationKey {
			authentication: 70,
		}),
		probe(AuthenticationMethodKey {
			method: 134,
		}),
		probe_encodable(ConfigStorageKey::new(ConfigKey::QueryRowBatchSize)),
		probe(TokenKey {
			token: 71,
		}),
		probe(TestKey {
			test: TestId(201),
		}),
		probe(NamespaceTestKey {
			namespace: NamespaceId(202),
			test: TestId(203),
		}),
		probe(TokenByValueKey {
			hash: vec![0xCD; 32],
		}),
		probe(SourceKey {
			source: SourceId(72),
		}),
		probe(NamespaceSourceKey {
			namespace: NamespaceId(73),
			source: SourceId(74),
		}),
		probe(SinkKey {
			sink: SinkId(75),
		}),
		probe(NamespaceSinkKey {
			namespace: NamespaceId(76),
			sink: SinkId(77),
		}),
		probe(RowSettingsKey {
			storage: StorageId::ringbuffer(RingBufferId::persistent(78)),
		}),
		probe(ProcedureKey {
			procedure: ProcedureId::persistent(79),
		}),
		probe(NamespaceProcedureKey {
			namespace: NamespaceId(80),
			procedure: ProcedureId::persistent(81),
		}),
		probe(ProcedureParamKey {
			procedure: ProcedureId::persistent(82),
			param_index: 83,
		}),
		probe(BindingKey {
			binding: BindingId(84),
		}),
		probe(NamespaceBindingKey {
			namespace: NamespaceId(85),
			binding: BindingId(86),
		}),
		probe(ColumnBlockKey {
			block: ColumnBlockId(88),
		}),
		probe(SeriesColumnBlockKey {
			series: SeriesId::persistent(89),
			partition: Partition::from_encoded(&u128::to_be_bytes(
				0xDEAD_BEEF_0000_0001_0000_0000_0000_0002,
			)),
			block: ColumnBlockId(90),
		}),
		probe(VersionEpochKey {
			bucket: EpochSeconds::new(93),
		}),
		probe(IdentityAttributeKey {
			attribute: 94,
		}),
		probe(IdentityAttributeValueKey {
			identity: IdentityId::anonymous(),
			attribute: 95,
		}),
		probe(PartitionedRowKey {
			storage: StorageId::table(TableId::persistent(96)),
			partition: Partition::from_encoded(&[97]),
			row: RowNumber(98),
		}),
		probe(PartitionKey {
			object: ObjectId::table(TableId::persistent(99)),
			partition: Partition::from_encoded(&[100]),
		}),
		probe(QueueKey {
			queue: QueueId(101),
		}),
		probe(NamespaceQueueKey {
			namespace: NamespaceId(102),
			queue: QueueId(103),
		}),
		probe_encodable(QueueDeduplicationKey::new(QueueId(104), [0xFFu8, 0x00, 0xFF])),
		probe(RelationshipKey {
			relationship: RelationshipId(105),
		}),
		probe(SeriesRowKey {
			storage: StorageId::series(SeriesId::persistent(106)),
			variant_tag: Some(5),
			key: 107,
			sequence: 108,
		}),
		probe(PartitionedSeriesRowKey {
			storage: StorageId::series(SeriesId::persistent(109)),
			partition: Partition::from_encoded(&[110]),
			variant_tag: None,
			key: 111,
			sequence: 112,
		}),
		probe(QueuePartitionKey {
			queue: QueueId(113),
			spread: xxh3_64(&[114]).0,
			partition: Partition::from_encoded(&[114]),
		}),
		probe(QueueItemStateKey {
			queue: QueueId(115),
			partition: Partition::from_encoded(&[116]),
			row: RowNumber(117),
		}),
		probe(QueueDueKey {
			queue: QueueId(118),
			partition: Partition::from_encoded(&[119]),
			due: DateTime::from_order(120),
			row: RowNumber(121),
		}),
		probe(QueueAttemptKey {
			queue: QueueId(122),
			row: RowNumber(123),
			attempt: 124,
		}),
		probe(QueueKeyActiveKey {
			queue: QueueId(125),
			partition: Partition::from_encoded(&[126]),
			key_hash: 127,
			row: RowNumber(128),
		}),
		probe(SortedViewRowKey::new(StorageId::view(129), SortRun::new([0x00u8, 0xFF, 0x10]), RowNumber(130))),
		probe(PartitionedSortedViewRowKey::new(
			StorageId::view(131),
			Partition::from_encoded(&[132]),
			SortRun::new([0x10u8]),
			RowNumber(133),
		)),
		probe(WindowedViewGroupKey {
			windowed_view_group: WindowedViewGroupId(135),
		}),
		probe(NamespaceWindowedViewGroupKey {
			namespace: NamespaceId(136),
			windowed_view_group: WindowedViewGroupId(137),
		}),
		probe(EventTimeWatermarkKey {
			object: ObjectId::view(138),
		}),
	]
}

fn owned_field(field: &Field<'_>) -> OwnedField {
	match field {
		Field::UAsc(width, value) => Field::UAsc(*width, *value),
		Field::UDesc(width, value) => Field::UDesc(*width, *value),
		Field::BytesDesc(encoding, bytes) => Field::BytesDesc(*encoding, Cow::Owned(bytes.as_ref().to_vec())),
		Field::RawAsc(encoding, bytes) => Field::RawAsc(*encoding, Cow::Owned(bytes.as_ref().to_vec())),
	}
}

fn bounds_derived_from(key: &TaggedKey) -> Vec<TaggedKeyBound> {
	let mut out = vec![TaggedKeyBound::Kind(key.kind()), TaggedKeyBound::KindEnd(key.kind())];
	let fields = key.fields();

	for len in 0..=fields.len() {
		let head: SmallVec<[OwnedField; 6]> = fields[..len].iter().map(owned_field).collect();
		out.push(TaggedKeyBound::Prefix(key.kind(), head.clone()));
		if len > 0 {
			out.push(TaggedKeyBound::PrefixEnd(key.kind(), head));
		}
	}

	if let Some(Field::RawAsc(RawEncoding::Verbatim, bytes)) = fields.last()
		&& bytes.len() > 1
	{
		let mut head: SmallVec<[OwnedField; 6]> = fields[..fields.len() - 1].iter().map(owned_field).collect();
		head.push(Field::RawAsc(RawEncoding::Verbatim, Cow::Owned(bytes[..bytes.len() - 1].to_vec())));
		out.push(TaggedKeyBound::Prefix(key.kind(), head.clone()));
		out.push(TaggedKeyBound::PrefixEnd(key.kind(), head));
	}

	out
}

#[test]
fn every_bound_shape_orders_against_every_key_the_way_their_bytes_do() {
	let probes = all_probes();
	let bounds: Vec<TaggedKeyBound> = probes.iter().flat_map(|(key, _)| bounds_derived_from(key)).collect();

	for bound in &bounds {
		let bound_bytes = bound.encode();
		if bound_bytes.as_slice().is_empty() {
			continue;
		}
		for (key, key_bytes) in &probes {
			let probe = TaggedKeyBound::Key(key.clone());
			assert_eq!(
				bound.cmp(&probe),
				bound_bytes.as_slice().cmp(key_bytes.as_slice()),
				"bound order disagrees with encoded order\n  bound = {bound:?}\n  key \
				 = {key:?}\n  bound bytes = {:02x?}\n  key bytes = {:02x?}",
				bound_bytes.as_slice(),
				key_bytes.as_slice()
			);
		}
	}
}

#[test]
fn kind_end_is_the_spelling_that_agrees_with_bytes_for_a_whole_kind_span() {
	for (key, key_bytes) in all_probes() {
		let end = TaggedKeyBound::KindEnd(key.kind());
		let end_bytes = end.encode();
		let probe = TaggedKeyBound::Key(key.clone());

		assert_eq!(
			end.cmp(&probe),
			end_bytes.as_slice().cmp(key_bytes.as_slice()),
			"KindEnd disagrees with its bytes for {key:?}"
		);
		assert_eq!(
			end_bytes.as_slice(),
			TaggedKeyBound::PrefixEnd(key.kind(), SmallVec::new()).encode().as_slice(),
			"KindEnd and an empty PrefixEnd must still encode alike for {key:?}"
		);
	}
}

#[test]
fn test_every_variant_round_trips_through_the_shared_decoder() {
	for (key, bytes) in all_probes() {
		assert_eq!(TaggedKey::decode(&bytes), Some(key.clone()), "{key:?}");
	}
}

#[test]
fn test_encoding_through_any_key_is_byte_identical() {
	for (key, bytes) in all_probes() {
		assert_eq!(key.encode(), bytes, "{key:?}");
	}
}

#[test]
fn test_probes_cover_every_live_kind() {
	let mut kinds: Vec<u8> = all_probes().iter().map(|(key, _)| key.kind() as u8).collect();
	kinds.sort_unstable();
	kinds.dedup();
	assert_eq!(kinds.len(), 89);
}

#[test]
fn test_decode_rejects_bytes_that_name_no_live_kind() {
	assert_eq!(TaggedKey::decode(&EncodedKey::new(Vec::<u8>::new())), None);
	for hole in [0x24u8, 0x25, 0x26, 0x3F] {
		assert_eq!(TaggedKey::decode(&EncodedKey::new(vec![!hole, 0x00, 0x01])), None);
	}
}

#[test]
fn test_decode_rejects_a_truncated_payload() {
	let bytes = RowKey {
		storage: StorageId::table(TableId::persistent(1)),
		row: RowNumber(1),
	}
	.encode();
	let mut truncated = bytes.as_slice().to_vec();
	truncated.truncate(truncated.len() - 1);
	assert_eq!(TaggedKey::decode(&EncodedKey::new(truncated)), None);
}

#[test]
fn test_index_entry_with_an_empty_suffix_round_trips() {
	let key = IndexEntryKey::new(
		ObjectId::table(TableId::persistent(1)),
		IndexId::primary(PrimaryKeyId(1)),
		EncodedIndexKey::new([0u8; 0]),
	);
	let bytes = key.encode();
	assert_eq!(TaggedKey::from(key.clone()).encode(), bytes);
	assert_eq!(TaggedKey::decode(&bytes), Some(TaggedKey::from(key)));
}

#[test]
fn test_any_key_fits_two_machine_words_beyond_an_encoded_key() {
	assert_eq!(size_of::<EncodedKey>(), 48);
	assert_eq!(size_of::<TaggedKey>(), 112);
	assert_eq!(size_of::<PartitionedSortedViewRowKey>(), 112);
}

#[test]
fn flow_storage_names_the_storage_of_every_flow_key_and_none_for_the_rest() {
	let view = StorageId::view(1);
	let on_the_view: [TaggedKey; 9] = [
		RowKey {
			storage: view,
			row: RowNumber(1),
		}
		.into(),
		PartitionedRowKey::new(view, Partition::from_encoded(&[1]), RowNumber(1)).into(),
		SortedViewRowKey::new(view, SortRun::new([0x10u8]), RowNumber(1)).into(),
		PartitionedSortedViewRowKey::new(
			view,
			Partition::from_encoded(&[1]),
			SortRun::new([0x10u8]),
			RowNumber(1),
		)
		.into(),
		SeriesRowKey {
			storage: view,
			variant_tag: None,
			key: 0,
			sequence: 0,
		}
		.into(),
		PartitionedSeriesRowKey::new(view, Partition::from_encoded(&[1]), None, 0, 0).into(),
		PartitionKey::new(ObjectId::View(ViewId(1)), Partition::from_encoded(&[1])).into(),
		RingBufferMetadataKey::new(view).into(),
		SeriesPartitionMetadataKey::new(view, Partition::from_encoded(&[1])).into(),
	];
	for key in on_the_view {
		assert_eq!(key.flow_storage(), Some(view), "{key:?} is a key a flow writes on its view");
	}

	let queue_partition: TaggedKey =
		PartitionKey::new(ObjectId::Queue(QueueId(1)), Partition::from_encoded(&[1])).into();
	assert_eq!(
		queue_partition.flow_storage(),
		Some(StorageId::queue(QueueId(1))),
		"a partition key of a queue must name the queue, otherwise a queue view cannot write it"
	);

	let not_flow_keys: [TaggedKey; 5] = [
		IndexEntryKey::new(
			ObjectId::table(TableId::persistent(1)),
			IndexId::primary(PrimaryKeyId(1)),
			EncodedIndexKey::new([0x01u8]),
		)
		.into(),
		QueueDeduplicationKey::new(QueueId(1), [0x01u8]).into(),
		ViewKey::new(ViewId(1)).into(),
		RowSequenceKey::new(view).into(),
		ViewEvictionKey::new(ViewId(1)).into(),
	];
	for key in not_flow_keys {
		assert_eq!(key.flow_storage(), None, "{key:?} is not a key a flow commit may carry");
	}
}
