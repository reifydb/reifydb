// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::serializer::KeySerializer;

use super::*;

#[test]
fn queue_key_encode_decode_roundtrip() {
	let encoded = QueueKey::encoded(QueueId(42));
	let decoded = QueueKey::decode(&encoded).unwrap();
	assert_eq!(decoded.queue, QueueId(42));
}

#[test]
fn test_decode_rejects_foreign_kind() {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::NamespaceQueue as u8).extend_u64(7u64);
	assert!(QueueKey::decode(&serializer.to_encoded_key()).is_none());
}

#[test]
fn test_full_scan_brackets_every_queue_key() {
	let range = QueueKey::full_scan().encode();

	let Bound::Included(start) = &range.start else {
		panic!("expected an included start bound")
	};
	let Bound::Included(end) = &range.end else {
		panic!("expected an included end bound")
	};

	assert_eq!(start.as_slice(), &[!(KeyTag::Queue as u8)]);
	assert_eq!(end.as_slice(), &[!(KeyTag::Queue as u8 - 1)]);
	assert!(start.as_slice() < end.as_slice(), "the range must be non-empty under byte order");

	for id in [QueueId(1), QueueId(u64::MAX)] {
		let key = QueueKey::encoded(id);
		assert!(
			key.as_slice() >= start.as_slice() && key.as_slice() <= end.as_slice(),
			"queue {id:?} must fall inside the scan range"
		);
	}
}

#[test]
fn test_full_scan_excludes_the_neighbouring_kind() {
	let range = QueueKey::full_scan().encode();
	let Bound::Included(start) = &range.start else {
		panic!("expected an included start bound")
	};
	let Bound::Included(end) = &range.end else {
		panic!("expected an included end bound")
	};

	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::NamespaceQueue as u8).extend_u64(1u64);
	let foreign = serializer.to_encoded_key();

	assert!(
		foreign.as_slice() < start.as_slice() || foreign.as_slice() > end.as_slice(),
		"a NamespaceQueue key must fall outside the QueueKey scan range"
	);
}

fn legacy_encode(key: &QueueKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::Queue as u8).extend_u64(key.queue);
	serializer.to_encoded_key()
}

#[test]
fn matches_legacy_byte_layout() {
	for id in [QueueId(0), QueueId(1), QueueId(u64::MAX)] {
		let key = QueueKey {
			queue: id,
		};
		assert_eq!(legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

use reifydb_codec::key::encoded::EncodedKeyRange;

fn contains(range: &EncodedKeyRange, key: &EncodedKey) -> bool {
	let after_start = match &range.start {
		Bound::Included(start) => key.as_slice() >= start.as_slice(),
		Bound::Excluded(start) => key.as_slice() > start.as_slice(),
		Bound::Unbounded => true,
	};
	let before_end = match &range.end {
		Bound::Included(end) => key.as_slice() <= end.as_slice(),
		Bound::Excluded(end) => key.as_slice() < end.as_slice(),
		Bound::Unbounded => true,
	};
	after_start && before_end
}

#[test]
fn test_attempt_key_roundtrips() {
	let key = QueueAttemptKey {
		queue: QueueId(7),
		row: RowNumber(42),
		attempt: u32::MAX,
	};

	assert_eq!(QueueAttemptKey::decode(&key.encode()), Some(key));
}

#[test]
fn test_attempt_zero_roundtrips() {
	let key = QueueAttemptKey {
		queue: QueueId(0),
		row: RowNumber(0),
		attempt: 0,
	};

	assert_eq!(QueueAttemptKey::decode(&key.encode()), Some(key));
}

#[test]
fn test_item_scan_excludes_neighbouring_items_and_queues() {
	let range = QueueAttemptKey::item_scan(QueueId(3), RowNumber(5)).encode();

	assert!(contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(5), 0)));
	assert!(contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(5), u32::MAX)));
	assert!(!contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(6), 0)));
	assert!(!contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(4), 0)));
	assert!(!contains(&range, &QueueAttemptKey::encoded(QueueId(4), RowNumber(5), 0)));
}

#[test]
fn test_queue_scan_covers_every_item_of_one_queue_only() {
	let range = QueueAttemptKey::queue_scan(QueueId(3)).encode();

	assert!(contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(0), 0)));
	assert!(contains(&range, &QueueAttemptKey::encoded(QueueId(3), RowNumber(u64::MAX), 9)));
	assert!(!contains(&range, &QueueAttemptKey::encoded(QueueId(2), RowNumber(1), 0)));
	assert!(!contains(&range, &QueueAttemptKey::encoded(QueueId(4), RowNumber(1), 0)));
}

#[test]
fn queue_item_state_key_a_foreign_kind_does_not_decode() {
	let foreign = QueueItemStateKey::encoded(QueueId(1), Partition(0), RowNumber(1));

	assert_eq!(QueueAttemptKey::decode(&foreign), None);
}

#[test]
fn queue_deduplication_key_encode_decode_roundtrip() {
	let encoded = QueueDeduplicationKey::encoded(QueueId(3), b"invoice-42");
	let decoded = QueueDeduplicationKey::decode(&encoded).unwrap();
	assert_eq!(decoded.queue, QueueId(3));
	assert_eq!(decoded.tail.as_slice(), b"invoice-42");
}

#[test]
fn test_arbitrary_bytes_survive_the_tail_encoding() {
	for key in
		[vec![], vec![0x00], vec![0xff], vec![0xff, 0x00, 0xff], "order/\u{00e9}\u{4e2d}".as_bytes().to_vec()]
	{
		let encoded = QueueDeduplicationKey::encoded(QueueId(1), key.clone());
		let decoded = QueueDeduplicationKey::decode(&encoded).unwrap();
		assert_eq!(decoded.tail.as_slice(), key.as_slice(), "tail {key:?} must round-trip unchanged");
	}
}

#[test]
fn test_the_same_key_in_two_queues_encodes_differently() {
	let a = QueueDeduplicationKey::encoded(QueueId(1), b"same");
	let b = QueueDeduplicationKey::encoded(QueueId(2), b"same");
	assert_ne!(a, b);
}

#[test]
fn test_full_scan_contains_only_the_target_queue() {
	let range = QueueDeduplicationKey::full_scan(QueueId(3)).encode();
	let Bound::Included(start) = &range.start else {
		panic!("expected an included start bound")
	};
	let Bound::Excluded(end) = &range.end else {
		panic!("expected an excluded end bound")
	};

	assert!(start.as_slice() < end.as_slice(), "the range must be non-empty under byte order");

	for key in [vec![], b"a".to_vec(), vec![0xff; 64]] {
		let inside = QueueDeduplicationKey::encoded(QueueId(3), key.clone());
		assert!(
			inside.as_slice() >= start.as_slice() && inside.as_slice() < end.as_slice(),
			"key {key:?} in queue 3 must fall inside the scan range"
		);
	}

	for queue in [QueueId(2), QueueId(4)] {
		let neighbour = QueueDeduplicationKey::encoded(queue, b"a");
		assert!(
			neighbour.as_slice() < start.as_slice() || neighbour.as_slice() >= end.as_slice(),
			"queue {queue:?} must fall outside queue 3's scan range"
		);
	}
}

#[test]
fn test_a_foreign_or_truncated_key_does_not_decode() {
	let encoded = QueueDeduplicationKey::encoded(QueueId(3), b"invoice-42");

	let mut wrong_kind = encoded.as_slice().to_vec();
	wrong_kind[0] = KeyTag::Queue as u8;
	assert_eq!(QueueDeduplicationKey::decode(&EncodedKey::new(wrong_kind)), None);

	let truncated = encoded.as_slice()[..5].to_vec();
	assert_eq!(QueueDeduplicationKey::decode(&EncodedKey::new(truncated)), None);
}

#[test]
fn test_partition_key_roundtrips_at_both_partition_bounds() {
	for partition in [Partition(0), Partition(1), Partition(u128::MAX)] {
		let encoded = QueuePartitionKey::encoded(QueueId(7), partition);
		let decoded = QueuePartitionKey::decode(&encoded).unwrap();
		assert_eq!(decoded.queue, QueueId(7));
		assert_eq!(decoded.partition, partition);
	}
}

#[test]
fn test_item_state_key_roundtrips() {
	let encoded = QueueItemStateKey::encoded(QueueId(3), Partition(5), RowNumber(42));
	let decoded = QueueItemStateKey::decode(&encoded).unwrap();
	assert_eq!(decoded.queue, QueueId(3));
	assert_eq!(decoded.partition, Partition(5));
	assert_eq!(decoded.row, RowNumber(42));
}

#[test]
fn test_due_key_roundtrips_at_epoch_and_far_future() {
	for nanos in [0i64, 1, 4_102_444_800_000_000_000, i64::MAX] {
		let due = DateTime::from_nanos(nanos);
		let encoded = QueueDueKey::encoded(QueueId(1), Partition(2), due, RowNumber(9));
		let decoded = QueueDueKey::decode(&encoded).unwrap();
		assert_eq!(decoded.due.to_nanos(), nanos);
		assert_eq!(decoded.row, RowNumber(9));
		assert_eq!(decoded.partition, Partition(2));
	}
}

#[test]
fn test_partition_scan_excludes_neighbouring_partitions() {
	for partition in [Partition(0), Partition(1), Partition(u128::MAX)] {
		let range = QueueItemStateKey::partition_scan(QueueId(4), partition).encode();

		assert!(contains(&range, &QueueItemStateKey::encoded(QueueId(4), partition, RowNumber(0))));
		assert!(contains(&range, &QueueItemStateKey::encoded(QueueId(4), partition, RowNumber(u64::MAX))));

		for other in [Partition(partition.0.wrapping_sub(1)), Partition(partition.0.wrapping_add(1))] {
			let neighbour = QueueItemStateKey::encoded(QueueId(4), other, RowNumber(1));
			assert!(!contains(&range, &neighbour), "partition {other:?} must fall outside {partition:?}");
		}

		let other_queue = QueueItemStateKey::encoded(QueueId(5), partition, RowNumber(1));
		assert!(!contains(&range, &other_queue), "queue 5 must fall outside queue 4's partition scan");
	}
}

#[test]
fn test_queue_scan_covers_every_partition_of_one_queue_only() {
	let range = QueueDueKey::queue_scan(QueueId(4)).encode();

	for partition in [Partition(0), Partition(1), Partition(u128::MAX)] {
		let inside = QueueDueKey::encoded(QueueId(4), partition, DateTime::from_nanos(7), RowNumber(1));
		assert!(contains(&range, &inside), "partition {partition:?} must fall inside the queue scan");
	}

	for queue in [QueueId(3), QueueId(5)] {
		let outside = QueueDueKey::encoded(queue, Partition(0), DateTime::from_nanos(7), RowNumber(1));
		assert!(!contains(&range, &outside), "queue {queue:?} must fall outside queue 4's scan");
	}
}

#[test]
fn test_due_keys_sort_latest_due_first() {
	let earlier = QueueDueKey::encoded(QueueId(1), Partition(0), DateTime::from_nanos(1_000), RowNumber(1));
	let later = QueueDueKey::encoded(QueueId(1), Partition(0), DateTime::from_nanos(2_000), RowNumber(1));

	assert!(later.as_slice() < earlier.as_slice(), "the later due time must encode to the smaller key");
}

#[test]
fn queue_partition_key_a_foreign_kind_does_not_decode() {
	let encoded = QueueItemStateKey::encoded(QueueId(1), Partition(0), RowNumber(1));

	assert_eq!(QueuePartitionKey::decode(&encoded), None);
	assert_eq!(QueueDueKey::decode(&encoded), None);
	assert_eq!(QueueKeyActiveKey::decode(&EncodedKey::new(&encoded.as_slice()[..3])), None);
}

#[test]
fn test_key_active_key_roundtrips() {
	let encoded = QueueKeyActiveKey::encoded(QueueId(3), Partition(5), 0xDEAD_BEEF_CAFE_F00D, RowNumber(42));
	let decoded = QueueKeyActiveKey::decode(&encoded).unwrap();
	assert_eq!(decoded.queue, QueueId(3));
	assert_eq!(decoded.partition, Partition(5));
	assert_eq!(decoded.key_hash, 0xDEAD_BEEF_CAFE_F00D);
	assert_eq!(decoded.row, RowNumber(42));
}

#[test]
fn test_key_active_keys_sort_largest_row_first() {
	let first = QueueKeyActiveKey::encoded(QueueId(1), Partition(0), 77, RowNumber(1));
	let middle = QueueKeyActiveKey::encoded(QueueId(1), Partition(0), 77, RowNumber(5));
	let last = QueueKeyActiveKey::encoded(QueueId(1), Partition(0), 77, RowNumber(9));

	assert!(last.as_slice() < middle.as_slice());
	assert!(middle.as_slice() < first.as_slice());
}

#[test]
fn test_key_scan_excludes_neighbouring_keys_and_partitions() {
	let range = QueueKeyActiveKey::key_scan(QueueId(4), Partition(2), 77).encode();

	assert!(contains(&range, &QueueKeyActiveKey::encoded(QueueId(4), Partition(2), 77, RowNumber(0))));
	assert!(contains(&range, &QueueKeyActiveKey::encoded(QueueId(4), Partition(2), 77, RowNumber(u64::MAX))));

	for other_hash in [76u64, 78, 0, u64::MAX] {
		let neighbour = QueueKeyActiveKey::encoded(QueueId(4), Partition(2), other_hash, RowNumber(1));
		assert!(!contains(&range, &neighbour), "key hash {other_hash} must fall outside key 77");
	}

	let other_partition = QueueKeyActiveKey::encoded(QueueId(4), Partition(3), 77, RowNumber(1));
	assert!(!contains(&range, &other_partition), "partition 3 must fall outside partition 2");

	let other_queue = QueueKeyActiveKey::encoded(QueueId(5), Partition(2), 77, RowNumber(1));
	assert!(!contains(&range, &other_queue), "queue 5 must fall outside queue 4");
}

#[test]
fn test_partition_scan_covers_every_key_of_one_partition_only() {
	let range = QueueKeyActiveKey::partition_scan(QueueId(4), Partition(2)).encode();

	for key_hash in [0u64, 77, u64::MAX] {
		let inside = QueueKeyActiveKey::encoded(QueueId(4), Partition(2), key_hash, RowNumber(1));
		assert!(contains(&range, &inside), "key hash {key_hash} must fall inside the partition scan");
	}

	let other_partition = QueueKeyActiveKey::encoded(QueueId(4), Partition(3), 77, RowNumber(1));
	assert!(!contains(&range, &other_partition));
}

#[test]
fn test_schedule_keys_match_legacy_byte_layout() {
	let queue = QueueId(7);
	let partition = Partition(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210);
	let row = RowNumber(42);

	let mut legacy = KeySerializer::with_capacity(25);
	legacy.extend_u8(KeyTag::QueuePartition as u8).extend_u64(queue).extend_u128(partition.0);
	assert_eq!(legacy.to_encoded_key().as_slice(), QueuePartitionKey::encoded(queue, partition).as_slice());

	let mut legacy = KeySerializer::with_capacity(33);
	legacy.extend_u8(KeyTag::QueueItemState as u8).extend_u64(queue).extend_u128(partition.0).extend_u64(row.0);
	assert_eq!(legacy.to_encoded_key().as_slice(), QueueItemStateKey::encoded(queue, partition, row).as_slice());

	let due = DateTime::from_nanos(1_000);
	let mut legacy = KeySerializer::with_capacity(41);
	legacy.extend_u8(KeyTag::QueueDue as u8)
		.extend_u64(queue)
		.extend_u128(partition.0)
		.extend_datetime(&due)
		.extend_u64(row.0);
	assert_eq!(legacy.to_encoded_key().as_slice(), QueueDueKey::encoded(queue, partition, due, row).as_slice());

	let key_hash = 0xDEAD_BEEFu64;
	let mut legacy = KeySerializer::with_capacity(42);
	legacy.extend_u8(KeyTag::QueueKeyActive as u8)
		.extend_u64(queue)
		.extend_u128(partition.0)
		.extend_u64(key_hash)
		.extend_u64(row.0);
	assert_eq!(
		legacy.to_encoded_key().as_slice(),
		QueueKeyActiveKey::encoded(queue, partition, key_hash, row).as_slice()
	);
}

#[test]
fn queue_due_key_derive_matches_extend_datetime_before_the_epoch() {
	let queue = QueueId(7);
	let partition = Partition(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210);
	let row = RowNumber(42);
	let due = DateTime::from_nanos(-1);

	let mut legacy = KeySerializer::with_capacity(41);
	legacy.extend_u8(KeyTag::QueueDue as u8)
		.extend_u64(queue)
		.extend_u128(partition.0)
		.extend_datetime(&due)
		.extend_u64(row.0);
	assert_eq!(legacy.to_encoded_key().as_slice(), QueueDueKey::encoded(queue, partition, due, row).as_slice());
}
