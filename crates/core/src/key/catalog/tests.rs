// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encode_u64;
use reifydb_value::value::dictionary::DictionaryId;

use crate::{
	interface::catalog::vtable::VTableId,
	key::{
		KeyRangeCodec,
		catalog::{
			dictionary::{
				DictionaryEntryIndexKey, DictionaryEntryIndexKeyRange, DictionaryEntryKey,
				DictionaryKey,
			},
			index::IndexEntryKey,
		},
	},
};

fn serialize_object_id(object: &ObjectId) -> Vec<u8> {
	let mut serializer = KeySerializer::new();
	serializer.extend_object_id(*object);
	serializer.finish().to_vec()
}

fn serialize_index_id(index: &IndexId) -> Vec<u8> {
	let mut serializer = KeySerializer::new();
	serializer.extend_index_id(*index);
	serializer.finish().to_vec()
}

#[test]
fn test_object_id_ordering() {
	let object1 = ObjectId::table(TableId::persistent(1));
	let object2 = ObjectId::table(TableId::persistent(2));
	let object100 = ObjectId::table(TableId::persistent(100));
	let object200 = ObjectId::table(TableId::persistent(200));

	let bytes1 = serialize_object_id(&object1);
	let bytes2 = serialize_object_id(&object2);
	let bytes100 = serialize_object_id(&object100);
	let bytes200 = serialize_object_id(&object200);

	assert!(bytes2 < bytes1, "object(2) should be < object(1) in bytes");
	assert!(bytes200 < bytes100, "object(200) should be < object(100) in bytes");
	assert!(bytes100 < bytes2, "object(100) should be < object(2) in bytes");
}

#[test]
fn test_range_boundaries() {
	let object10 = ObjectId::table(TableId::persistent(10));
	let object9 = object10.prev();

	let bytes10 = serialize_object_id(&object10);
	let bytes9 = serialize_object_id(&object9);

	assert!(bytes9 > bytes10, "object(9) should be > object(10) in bytes");

	let view10 = ObjectId::view(10);
	let view9 = view10.prev();

	let vbytes10 = serialize_object_id(&view10);
	let vbytes9 = serialize_object_id(&view9);

	assert!(vbytes9 > vbytes10, "view(9) should be > view(10) in bytes");

	let virtual10 = ObjectId::vtable(10);
	let virtual9 = virtual10.prev();

	let tvbytes10 = serialize_object_id(&virtual10);
	let tvbytes9 = serialize_object_id(&virtual9);

	assert!(tvbytes9 > tvbytes10, "vtable(9) should be > vtable(10) in bytes");

	assert_ne!(bytes10, vbytes10, "table(10) should != view(10)");
	assert_ne!(bytes10, tvbytes10, "table(10) should != vtable(10)");
	assert_ne!(vbytes10, tvbytes10, "view(10) should != vtable(10)");
	assert_eq!(bytes10[0], 0x01, "table type byte should be 0x01");
	assert_eq!(vbytes10[0], 0x02, "view type byte should be 0x02");
	assert_eq!(tvbytes10[0], 0x03, "vtable type byte should be 0x03");

	let row_key_10_100 = vec![0xFC];
	let mut key1 = row_key_10_100.clone();
	key1.extend(&bytes10);
	key1.extend(&encode_u64(100u64));

	let mut key2 = row_key_10_100.clone();
	key2.extend(&bytes10);
	key2.extend(&encode_u64(200u64));

	let mut end_key = vec![0xFC];
	end_key.extend(&bytes9);

	assert!(key1 >= bytes10, "key1 should be >= start(object10)");
	assert!(key1 < end_key, "key1 should be < end(object9)");
	assert!(key2 >= bytes10, "key2 should be >= start(object10)");
	assert!(key2 < end_key, "key2 should be < end(object9)");
}

#[test]
fn test_vtable_serialization() {
	let virtual_object = ObjectId::vtable(42);
	let bytes = serialize_object_id(&virtual_object);
	let mut de = KeyDeserializer::from_bytes(&bytes);
	let deserialized = de.read_object_id().unwrap();
	assert_eq!(virtual_object, deserialized);
	assert_eq!(de.remaining(), 0);

	assert_eq!(bytes[0], 0x03);

	let virtual_id = VTableId(123);
	let object_from_id = ObjectId::from(virtual_id);
	let bytes_from_id = serialize_object_id(&object_from_id);
	let mut de = KeyDeserializer::from_bytes(&bytes_from_id);
	let deserialized_id = de.read_object_id().unwrap();
	assert_eq!(object_from_id, deserialized_id);
	assert_eq!(de.remaining(), 0);

	let virtual1 = ObjectId::vtable(1);
	let virtual2 = ObjectId::vtable(2);
	let bytes1 = serialize_object_id(&virtual1);
	let bytes2 = serialize_object_id(&virtual2);

	assert!(bytes2 < bytes1, "vtable(2) should be < vtable(1) in bytes");
}

#[test]
fn test_index_id_serialization() {
	let index = IndexId::primary(42);
	let bytes = serialize_index_id(&index);
	let mut de = KeyDeserializer::from_bytes(&bytes);
	let deserialized = de.read_index_id().unwrap();
	assert_eq!(index.as_u64(), deserialized.as_u64());
	assert_eq!(de.remaining(), 0);

	assert_eq!(bytes[0], 0x01);

	let primary_id = PrimaryKeyId(123);
	let index_from_id = IndexId::Primary(primary_id);
	let bytes_from_id = serialize_index_id(&index_from_id);
	let mut de = KeyDeserializer::from_bytes(&bytes_from_id);
	let deserialized_id = de.read_index_id().unwrap();
	assert_eq!(index_from_id.as_u64(), deserialized_id.as_u64());
	assert_eq!(de.remaining(), 0);
}

#[test]
fn test_index_id_ordering() {
	let index1 = IndexId::primary(1);
	let index2 = IndexId::primary(2);
	let index100 = IndexId::primary(100);
	let index200 = IndexId::primary(200);

	let bytes1 = serialize_index_id(&index1);
	let bytes2 = serialize_index_id(&index2);
	let bytes100 = serialize_index_id(&index100);
	let bytes200 = serialize_index_id(&index200);

	assert!(bytes2 < bytes1, "index(2) should be < index(1) in bytes");
	assert!(bytes200 < bytes100, "index(200) should be < index(100) in bytes");
	assert!(bytes100 < bytes2, "index(100) should be < index(2) in bytes");
}

#[test]
fn test_index_id_range_boundaries() {
	let index10 = IndexId::primary(10);
	let index11 = IndexId::primary(11);

	let bytes10 = serialize_index_id(&index10);
	let bytes11 = serialize_index_id(&index11);

	assert!(bytes11 < bytes10, "index(11) should be < index(10) in bytes");

	assert_eq!(bytes10.len(), 9, "IndexId(10) should be 9 bytes");
	assert_eq!(bytes10[0], 0x01, "Primary variant should have type byte 0x01");

	let next_index = IndexId::primary(11);
	let next_bytes = serialize_index_id(&next_index);

	assert!(next_bytes < bytes10, "index(11) should be < index(10) for proper range boundaries");
}

#[test]
fn test_index_entry_key_encoding_with_discriminator() {
	let object = ObjectId::table(TableId::persistent(42));
	let index = IndexId::primary(7);

	let object_bytes = serialize_object_id(&object);
	let index_bytes = serialize_index_id(&index);

	assert_eq!(object_bytes.len(), 9, "ObjectId(42) should be 9 bytes");
	assert_eq!(index_bytes.len(), 9, "IndexId(7) should be 9 bytes");

	assert_eq!(object_bytes[0], 0x01, "Table object should have type byte 0x01");
	assert_eq!(index_bytes[0], 0x01, "Primary index should have type byte 0x01");

	let total_prefix_size = 1 + 1 + object_bytes.len() + index_bytes.len();
	assert_eq!(total_prefix_size, 20, "Total IndexEntryKey prefix should be 20 bytes");
}

use reifydb_codec::key::{deserializer::KeyDeserializer, serializer::KeySerializer};

use super::{KeyDeserializerCatalogExt, KeySerializerCatalogExt};
use crate::interface::catalog::{
	id::{
		index::{IndexId, PrimaryKeyId},
		object::TableId,
	},
	object::ObjectId,
};

#[test]
fn test_index_id() {
	let mut serializer = KeySerializer::new();
	serializer.extend_index_id(IndexId::Primary(PrimaryKeyId(123456789)));
	let result = serializer.finish();

	assert_eq!(result.len(), 9);
	assert_eq!(result[0], 0x01);

	let mut serializer2 = KeySerializer::new();
	serializer2.extend_index_id(IndexId::Primary(PrimaryKeyId(1)));
	let result2 = serializer2.finish();

	assert!(result2[1..] > result[1..]);
}

#[test]
fn test_object_id() {
	let mut serializer = KeySerializer::new();
	serializer.extend_object_id(ObjectId::Table(TableId::persistent(987654321)));
	let result = serializer.finish();

	assert_eq!(result.len(), 9);
	assert_eq!(result[0], 0x01);

	let mut serializer2 = KeySerializer::new();
	serializer2.extend_object_id(ObjectId::Table(TableId::persistent(987654322)));
	let result2 = serializer2.finish();

	assert!(result2[1..] < result[1..]);
}

#[test]
fn test_read_object_id() {
	let mut ser = KeySerializer::new();
	let object = ObjectId::table(TableId::persistent(42));
	ser.extend_object_id(object);
	let bytes = ser.finish();

	let mut de = KeyDeserializer::from_bytes(&bytes);
	assert_eq!(de.read_object_id().unwrap(), object);
	assert!(de.is_empty());
}

#[test]
fn test_read_index_id() {
	let mut ser = KeySerializer::new();
	let index = IndexId::primary(999);
	ser.extend_index_id(index);
	let bytes = ser.finish();

	let mut de = KeyDeserializer::from_bytes(&bytes);
	assert_eq!(de.read_index_id().unwrap(), index);
	assert!(de.is_empty());
}

use std::ops::Bound;

#[test]
fn test_dictionary_key_encode_decode() {
	let key = DictionaryKey {
		dictionary: DictionaryId(0x1234),
	};
	let encoded = key.encode();
	let decoded = DictionaryKey::decode(&encoded).unwrap();
	assert_eq!(decoded.dictionary, key.dictionary);
}

#[test]
fn test_dictionary_entry_key_encode_decode() {
	let key = DictionaryEntryKey {
		dictionary: DictionaryId(42),
		hash: [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10],
	};
	let encoded = key.encode();
	let decoded = DictionaryEntryKey::decode(&encoded).unwrap();
	assert_eq!(decoded.dictionary, key.dictionary);
	assert_eq!(decoded.hash, key.hash);
}

#[test]
fn a_dictionary_entry_hash_made_of_0xff_bytes_still_round_trips() {
	let key = DictionaryEntryKey {
		dictionary: DictionaryId(42),
		hash: [0xff; 16],
	};
	let encoded = key.encode();
	assert_eq!(encoded.len(), 1 + 8 + 16);
	assert_eq!(DictionaryEntryKey::decode(&encoded).unwrap(), key);
}

#[test]
fn test_dictionary_entry_index_key_encode_decode() {
	let key = DictionaryEntryIndexKey {
		dictionary: DictionaryId(99),
		id: 12345,
	};
	let encoded = key.encode();
	let decoded = DictionaryEntryIndexKey::decode(&encoded).unwrap();
	assert_eq!(decoded.dictionary, key.dictionary);
	assert_eq!(decoded.id, key.id);
}

#[test]
fn test_dictionary_key_full_scan() {
	let range = DictionaryKey::full_scan();
	assert!(matches!(range.start, Bound::Included(_) | Bound::Excluded(_)));
	assert!(matches!(range.end, Bound::Included(_) | Bound::Excluded(_)));
}

#[test]
fn test_dictionary_entry_key_full_scan() {
	let range = DictionaryEntryKey::full_scan(DictionaryId(42)).encode();
	assert!(matches!(range.start, Bound::Included(_) | Bound::Excluded(_)));
	assert!(matches!(range.end, Bound::Included(_) | Bound::Excluded(_)));
}

#[test]
fn test_dictionary_entry_index_key_full_scan() {
	let range = DictionaryEntryIndexKey::full_scan(DictionaryId(42)).encode();
	assert!(matches!(range.start, Bound::Included(_) | Bound::Excluded(_)));
	assert!(matches!(range.end, Bound::Included(_) | Bound::Excluded(_)));
}

#[test]
fn test_dictionary_entry_index_key_range() {
	let range = DictionaryEntryIndexKeyRange::full(DictionaryId(42));
	let start = range.start();
	let end = range.end();
	assert!(start.is_some());
	assert!(end.is_some());
}

use crate::key::catalog::index::IndexKey;

#[test]
fn index_key_encode_decode() {
	let key = IndexKey {
		object: ObjectId::table(TableId::persistent(0xABCD)),
		index: IndexId::primary(0x123456789ABCDEF0u64),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xF3, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21,
		0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = IndexKey::decode(&encoded).unwrap();
	assert_eq!(key.object, 0xABCD);
	assert_eq!(key.index, 0x123456789ABCDEF0);
}

#[test]
fn index_key_order_preserving() {
	let key1 = IndexKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(100),
	};
	let key2 = IndexKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(200),
	};
	let key3 = IndexKey {
		object: ObjectId::table(TableId::persistent(2)),
		index: IndexId::primary(50),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use reifydb_value::value::value_type::ValueType;

use crate::{sort::SortDirection, value::index::shape::IndexShape};

#[test]
fn index_entry_key_2_encode_decode() {
	let layout =
		IndexShape::new(&[ValueType::Uint64, ValueType::Uint64], &[SortDirection::Asc, SortDirection::Asc])
			.unwrap();

	let mut index_key = layout.allocate_key();
	layout.set_u64(&mut index_key, 0, 100u64);
	layout.set_row_number(&mut index_key, 1, 1u64);

	let entry = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(42)),
		index: IndexId::primary(7),
		key: index_key.clone(),
	};

	let encoded = entry.encode();
	let decoded = IndexEntryKey::decode(&encoded).unwrap();

	assert_eq!(decoded.object, ObjectId::table(TableId::persistent(42)));
	assert_eq!(decoded.index, IndexId::primary(7));
	assert_eq!(decoded.key.as_slice(), index_key.as_slice());
}

#[test]
fn test_ordering() {
	let layout = IndexShape::new(&[ValueType::Uint64], &[SortDirection::Asc]).unwrap();

	let mut key1 = layout.allocate_key();
	layout.set_u64(&mut key1, 0, 100u64);

	let mut key2 = layout.allocate_key();
	layout.set_u64(&mut key2, 0, 200u64);

	let entry1 = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(1),
		key: key1,
	};

	let entry2 = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(1),
		key: key2,
	};

	let encoded1 = entry1.encode();
	let encoded2 = entry2.encode();

	assert!(encoded1.as_slice() < encoded2.as_slice());
}

#[test]
fn test_index_range() {
	let range = IndexEntryKey::index_range(ObjectId::table(TableId::persistent(10)), IndexId::primary(5)).encode();

	let layout = IndexShape::new(&[ValueType::Uint64], &[SortDirection::Asc]).unwrap();

	let mut key = layout.allocate_key();
	layout.set_u64(&mut key, 0, 50u64);

	let entry = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(10)),
		index: IndexId::primary(5),
		key,
	};

	let encoded = entry.encode();

	if let (Bound::Included(start), Bound::Excluded(end)) = (&range.start, &range.end) {
		assert!(encoded.as_slice() >= start.as_slice());
		assert!(encoded.as_slice() < end.as_slice());
	} else {
		panic!("Expected Included/Excluded bounds");
	}

	let entry2 = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(10)),
		index: IndexId::primary(6),
		key: layout.allocate_key(),
	};

	let encoded2 = entry2.encode();

	if let (Bound::Included(start), Bound::Excluded(end)) = (&range.start, &range.end) {
		assert!(encoded2.as_slice() < start.as_slice() || encoded2.as_slice() >= end.as_slice());
	}
}

#[test]
fn test_key_prefix_range() {
	let layout =
		IndexShape::new(&[ValueType::Uint64, ValueType::Uint64], &[SortDirection::Asc, SortDirection::Asc])
			.unwrap();

	let mut key = layout.allocate_key();
	layout.set_u64(&mut key, 0, 100u64);
	layout.set_row_number(&mut key, 1, 0u64);

	let prefix = &key.as_slice()[..layout.fields[1].offset];
	let range =
		IndexEntryKey::key_prefix_range(ObjectId::table(TableId::persistent(1)), IndexId::primary(1), prefix)
			.encode();

	layout.set_row_number(&mut key, 1, 999u64);
	let entry = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(1),
		key: key.clone(),
	};

	let encoded = entry.encode();

	if let (Bound::Included(start), Bound::Excluded(end)) = (&range.start, &range.end) {
		assert!(encoded.as_slice() >= start.as_slice());
		assert!(encoded.as_slice() < end.as_slice());
	}

	let mut key2 = layout.allocate_key();
	layout.set_u64(&mut key2, 0, 200u64);
	layout.set_row_number(&mut key2, 1, 1u64);

	let entry2 = IndexEntryKey {
		object: ObjectId::table(TableId::persistent(1)),
		index: IndexId::primary(1),
		key: key2,
	};

	let encoded2 = entry2.encode();

	if let Bound::Excluded(end) = &range.end {
		assert!(encoded2.as_slice() >= end.as_slice());
	}
}

use reifydb_value::value::sumtype::SumTypeId;

use crate::key::catalog::object::SumTypeKey;

#[test]
fn sum_type_key_encode_decode() {
	let key = SumTypeKey {
		sumtype: SumTypeId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = SumTypeKey::decode(&encoded).unwrap();
	assert_eq!(decoded.sumtype, SumTypeId(0xABCD));
}

use crate::{interface::catalog::id::object::ViewId, key::catalog::object::ViewKey};

#[test]
fn view_key_encode_decode() {
	let key = ViewKey {
		view: ViewId(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xEF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = ViewKey::decode(&encoded).unwrap();
	assert_eq!(key.view, 0xABCD);
}

use crate::key::{catalog::object::ViewRingBufferKey, tag::KeyTag};

#[test]
fn view_ringbuffer_key_encode_decode() {
	let key = ViewRingBufferKey::new(ViewId(0xABCD));
	let encoded = key.encode();
	assert_eq!(KeyTag::of(&encoded), Some(KeyTag::ViewRingBuffer));
	assert_eq!(ViewRingBufferKey::decode(&encoded).unwrap().view, 0xABCD);
}

use crate::key::catalog::object::ViewQueueKey;

#[test]
fn view_queue_key_encode_decode() {
	let key = ViewQueueKey::new(ViewId(0xABCD));
	let encoded = key.encode();
	assert_eq!(KeyTag::of(&encoded), Some(KeyTag::ViewQueue));
	assert_eq!(ViewQueueKey::decode(&encoded).unwrap().view, 0xABCD);
}

use crate::key::catalog::object::TableKey;

#[test]
fn table_key_encode_decode() {
	let key = TableKey {
		table: TableId::persistent(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xFD, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = TableKey::decode(&encoded).unwrap();
	assert_eq!(key.table, TableId::persistent(0xABCD));
}

#[test]
fn table_key_order_preserving() {
	let key1 = TableKey {
		table: TableId::persistent(1),
	};
	let key2 = TableKey {
		table: TableId::persistent(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

use crate::{interface::catalog::id::connector::SourceId, key::catalog::object::SourceKey};

#[test]
fn source_key_encode_decode() {
	let key = SourceKey {
		source: SourceId(0x1234),
	};
	let encoded = key.encode();
	let decoded = SourceKey::decode(&encoded).unwrap();
	assert_eq!(decoded.source, SourceId(0x1234));
	assert_eq!(key, decoded);
}

use crate::{interface::catalog::id::connector::SinkId, key::catalog::object::SinkKey};

#[test]
fn sink_key_encode_decode() {
	let key = SinkKey {
		sink: SinkId(0x1234),
	};
	let encoded = key.encode();
	let decoded = SinkKey::decode(&encoded).unwrap();
	assert_eq!(decoded.sink, SinkId(0x1234));
	assert_eq!(key, decoded);
}

use crate::{interface::catalog::id::object::WindowedViewGroupId, key::catalog::object::WindowedViewGroupKey};

#[test]
fn windowed_view_group_key_encode_decode() {
	let key = WindowedViewGroupKey {
		windowed_view_group: WindowedViewGroupId(0x1234),
	};
	let encoded = key.encode();
	let decoded = WindowedViewGroupKey::decode(&encoded).unwrap();
	assert_eq!(decoded.windowed_view_group, WindowedViewGroupId(0x1234));
	assert_eq!(key, decoded);
}

use crate::{interface::catalog::id::object::DurableSubscriptionId, key::catalog::object::DurableSubscriptionKey};

#[test]
fn durable_subscription_key_encode_decode() {
	let key = DurableSubscriptionKey {
		durable_subscription: DurableSubscriptionId(0x1234),
	};
	let encoded = key.encode();
	let decoded = DurableSubscriptionKey::decode(&encoded).unwrap();
	assert_eq!(decoded.durable_subscription, DurableSubscriptionId(0x1234));
	assert_eq!(key, decoded);
}

use crate::{interface::catalog::id::object::RelationshipId, key::catalog::object::RelationshipKey};

#[test]
fn relationship_key_encode_decode() {
	let key = RelationshipKey {
		relationship: RelationshipId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = RelationshipKey::decode(&encoded).unwrap();
	assert_eq!(decoded.relationship, RelationshipId(0xABCD));
}

use crate::{
	interface::catalog::id::column::{ColumnId, ColumnPropertyId},
	key::catalog::object::ColumnPropertyKey,
};

#[test]
fn column_property_key_encode_decode() {
	let key = ColumnPropertyKey {
		column: ColumnId(0xABCD),
		property: ColumnPropertyId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xF6, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21, 0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = ColumnPropertyKey::decode(&encoded).unwrap();
	assert_eq!(key.column, 0xABCD);
	assert_eq!(key.property, 0x123456789ABCDEF0);
}

#[test]
fn column_property_key_order_preserving() {
	let key1 = ColumnPropertyKey {
		column: ColumnId(1),
		property: ColumnPropertyId(100),
	};
	let key2 = ColumnPropertyKey {
		column: ColumnId(1),
		property: ColumnPropertyId(200),
	};
	let key3 = ColumnPropertyKey {
		column: ColumnId(2),
		property: ColumnPropertyId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use crate::{interface::catalog::id::routine::HandlerId, key::catalog::handler::HandlerKey};

#[test]
fn handler_key_encode_decode() {
	let key = HandlerKey {
		handler: HandlerId(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xD4, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let decoded = HandlerKey::decode(&encoded).unwrap();
	assert_eq!(decoded.handler, HandlerId(0xABCD));
}

#[test]
fn handler_key_order_preserving() {
	let key1 = HandlerKey {
		handler: HandlerId(1),
	};
	let key2 = HandlerKey {
		handler: HandlerId(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

use crate::{interface::catalog::id::object::NamespaceId, key::catalog::handler::VariantHandlerKey};

#[test]
fn variant_handler_key_encode_decode() {
	let key = VariantHandlerKey {
		namespace: NamespaceId(0xABCD),
		sumtype: SumTypeId(0x1234),
		variant_tag: 5,
		handler: HandlerId(0x6789),
	};
	let encoded = key.encode();
	let expected: Vec<u8> = vec![
		0xD2, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xED, 0xCB,
		0xFA, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x98, 0x76,
	];
	assert_eq!(encoded.as_slice(), expected);

	let decoded = VariantHandlerKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.sumtype, SumTypeId(0x1234));
	assert_eq!(decoded.variant_tag, 5);
	assert_eq!(decoded.handler, HandlerId(0x6789));
}

#[test]
fn variant_handler_key_order_preserving() {
	let key1 = VariantHandlerKey {
		namespace: NamespaceId::SYSTEM,
		sumtype: SumTypeId(5),
		variant_tag: 3,
		handler: HandlerId(100),
	};
	let key2 = VariantHandlerKey {
		namespace: NamespaceId::SYSTEM,
		sumtype: SumTypeId(5),
		variant_tag: 3,
		handler: HandlerId(200),
	};
	let key3 = VariantHandlerKey {
		namespace: NamespaceId::SYSTEM,
		sumtype: SumTypeId(5),
		variant_tag: 4,
		handler: HandlerId(1),
	};
	let key4 = VariantHandlerKey {
		namespace: NamespaceId::DEFAULT,
		sumtype: SumTypeId(1),
		variant_tag: 0,
		handler: HandlerId(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();
	let encoded4 = key4.encode();

	assert!(encoded4 < encoded3, "ordering not preserved");
	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

#[test]
fn test_variant_scan() {
	let ns = NamespaceId::SYSTEM;
	let st = SumTypeId(10);
	let tag = 5u8;

	let range = VariantHandlerKey::variant_scan(ns, st, tag).encode();
	let start = match &range.start {
		Bound::Included(k) | Bound::Excluded(k) => k,
		Bound::Unbounded => panic!("expected bounded start"),
	};
	let end = match &range.end {
		Bound::Included(k) | Bound::Excluded(k) => k,
		Bound::Unbounded => panic!("expected bounded end"),
	};

	let key = VariantHandlerKey {
		namespace: ns,
		sumtype: st,
		variant_tag: tag,
		handler: HandlerId(42),
	};
	let encoded = key.encode();
	assert!(encoded.as_slice() >= start.as_slice());
	assert!(encoded.as_slice() <= end.as_slice());

	let other = VariantHandlerKey {
		namespace: ns,
		sumtype: st,
		variant_tag: tag + 1,
		handler: HandlerId(42),
	};
	let other_encoded = other.encode();
	assert!(other_encoded.as_slice() < start.as_slice());
}

use crate::{interface::catalog::id::connector::BindingId, key::catalog::handler::BindingKey};

#[test]
fn binding_key_encode_decode() {
	let key = BindingKey {
		binding: BindingId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = BindingKey::decode(&encoded).unwrap();
	assert_eq!(decoded.binding, 0xABCD);
}

use crate::key::catalog::index::PrimaryKeyKey;

#[test]
fn primary_key_key_encode_decode() {
	let key = PrimaryKeyKey {
		primary_key: PrimaryKeyId(0xABCD),
	};
	let encoded = key.encode();
	let decoded = PrimaryKeyKey::decode(&encoded).unwrap();
	assert_eq!(decoded.primary_key, PrimaryKeyId(0xABCD));
}

use crate::key::{any::TaggedKey, namespace::NamespaceDurableSubscriptionKey};

#[test]
fn durable_subscription_keys_carry_their_own_tags_and_order() {
	let row = DurableSubscriptionKey::new(DurableSubscriptionId(5));
	let link = NamespaceDurableSubscriptionKey::new(NamespaceId(3), DurableSubscriptionId(5));

	assert_eq!(KeyTag::DurableSubscription as u8, 0x64);
	assert_eq!(KeyTag::NamespaceDurableSubscription as u8, 0x65);
	assert_eq!(DurableSubscriptionKey::TAG, KeyTag::DurableSubscription);
	assert_eq!(NamespaceDurableSubscriptionKey::TAG, KeyTag::NamespaceDurableSubscription);

	let row_bytes = row.encode();
	let link_bytes = link.encode();
	assert_eq!(DurableSubscriptionKey::decode(&row_bytes), Some(row.clone()));
	assert_eq!(NamespaceDurableSubscriptionKey::decode(&link_bytes), Some(link.clone()));
	assert_eq!(DurableSubscriptionKey::decode(&link_bytes), None);
	assert_eq!(NamespaceDurableSubscriptionKey::decode(&row_bytes), None);

	assert_eq!(TaggedKey::decode(&row_bytes).map(|key| key.kind()), Some(KeyTag::DurableSubscription));
	assert_eq!(TaggedKey::decode(&link_bytes).map(|key| key.kind()), Some(KeyTag::NamespaceDurableSubscription));

	let lower = DurableSubscriptionKey::new(DurableSubscriptionId(1)).encode();
	let higher = DurableSubscriptionKey::new(DurableSubscriptionId(2)).encode();
	assert!(higher < lower, "ordering not preserved");
}
