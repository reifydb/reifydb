// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{encode_u64_asc, encode_u128_asc};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use super::{SuffixBytes, typed_key};
use crate::key::{
	operator::{
		keyspace::{
			due::{CustomManagedLatest, CustomManagedLatestKey, RollingAgeOutKey, TumblingSealSuffix},
			extremum::{Extremum, ExtremumSuffix},
			join::{JoinLeft, JoinRight},
			row_ttl::PartitionedRowTtlEntryKey,
		},
		state::{KeyspaceId, OperatorStateKey, group::GroupId},
		traits::Keyspace,
	},
	typed::direction::{Asc, Desc, KeyBytes, KeyScalar},
};

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not group-scoped but was written at group")]
fn a_root_only_keyspace_written_at_a_real_group_is_refused() {
	typed_key::<CustomManagedLatest>(
		GroupId::hashed(Hash128(1)),
		&CustomManagedLatestKey {
			group: Desc(GroupId::hashed(Hash128(2))),
		},
	);
}

#[test]
fn a_group_scoped_keyspace_still_accepts_a_real_group() {
	let key = typed_key::<JoinLeft>(GroupId::hashed(Hash128(1)), &Asc(RowNumber(5)));
	let (group, _, _) = OperatorStateKey::decode_inner(key.as_slice())
		.expect("a group state key must decode as its own framing");
	assert_eq!(group, GroupId::hashed(Hash128(1)), "a group-scoped keyspace must keep the group it was written at");
}

#[test]
fn a_multi_column_due_suffix_matches_the_bytes_the_index_is_written_with() {
	let threshold = 0x0102_0304_0506_0708u64;
	let owner = Hash128(0x1122_3344_5566_7788_99aa_bbcc_ddee_ff00);

	let typed = RollingAgeOutKey {
		threshold: Asc(threshold),
		owner: Desc(owner),
	}
	.to_suffix_bytes();

	let mut expected = encode_u64_asc(threshold).to_vec();
	expected.extend(owner.0.to_be_bytes().iter().map(|byte| !byte));
	assert_eq!(typed, expected);
}

#[test]
fn a_descending_column_sorts_larger_values_first_once_it_reaches_the_wire() {
	let small = RollingAgeOutKey {
		threshold: Asc(1),
		owner: Desc(Hash128(1)),
	}
	.to_suffix_bytes();
	let large = RollingAgeOutKey {
		threshold: Asc(1),
		owner: Desc(Hash128(u128::MAX)),
	}
	.to_suffix_bytes();

	assert!(large < small, "the larger owner must sort first on the wire");
}

#[test]
fn every_due_suffix_survives_the_round_trip_through_its_bytes() {
	for (threshold, window) in [(0u64, 0u64), (1, 2), (u64::MAX, u64::MAX), (7, u64::MAX)] {
		let key = TumblingSealSuffix {
			threshold: Asc(threshold),
			owner: Desc(Hash128(0xdead_beef)),
			window_start: Desc(window),
		};
		let bytes = key.to_suffix_bytes();
		assert_eq!(bytes.len(), 8 + 16 + 8, "threshold {threshold} window {window}");
		assert_eq!(TumblingSealSuffix::from_suffix_bytes(&bytes), Some(key));
	}
}

#[test]
fn a_due_suffix_of_the_wrong_width_is_refused_rather_than_read_short() {
	let full = RollingAgeOutKey {
		threshold: Asc(9),
		owner: Desc(Hash128(9)),
	}
	.to_suffix_bytes();

	assert_eq!(RollingAgeOutKey::from_suffix_bytes(&full[..full.len() - 1]), None);
	assert_eq!(RollingAgeOutKey::from_suffix_bytes(&[full.as_slice(), &[0u8]].concat()), None);
}

#[test]
fn a_typed_key_is_byte_identical_to_the_hand_rolled_one_it_replaces() {
	for row in [0u64, 1, 255, 256, u64::MAX] {
		let group = GroupId::hashed(Hash128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef));
		let typed = typed_key::<JoinLeft>(group, &Asc(RowNumber(row)));
		let legacy = OperatorStateKey::inner_encoded(group, KeyspaceId::JOIN_LEFT, encode_u64_asc(row));
		assert_eq!(typed.as_slice(), legacy.as_slice(), "row {row}");
	}
}

#[test]
fn the_keyspace_id_separates_two_keyspaces_that_share_a_suffix_type() {
	let group = GroupId::hashed(Hash128(7));
	let suffix = Asc(RowNumber(42));
	assert_ne!(typed_key::<JoinLeft>(group, &suffix).as_slice(), typed_key::<JoinRight>(group, &suffix).as_slice());
}

#[test]
fn the_group_leads_the_key_so_one_groups_rows_never_answer_for_another() {
	let suffix = Asc(RowNumber(1));
	let one = typed_key::<JoinLeft>(GroupId::hashed(Hash128(1)), &suffix);
	let two = typed_key::<JoinLeft>(GroupId::hashed(Hash128(2)), &suffix);
	assert_ne!(
		&one.as_slice()[..GroupId::WIDTH],
		&two.as_slice()[..GroupId::WIDTH],
		"the group must vary in the leading bytes"
	);
	assert_eq!(
		&one.as_slice()[GroupId::WIDTH..],
		&two.as_slice()[GroupId::WIDTH..],
		"nothing but the group may vary"
	);
}

#[test]
fn the_group_is_stored_descending_the_way_every_key_struct_declares_it() {
	let suffix = Asc(RowNumber(1));
	let one = typed_key::<JoinLeft>(GroupId::hashed(Hash128(1)), &suffix);
	let two = typed_key::<JoinLeft>(GroupId::hashed(Hash128(2)), &suffix);
	assert!(one.as_slice() > two.as_slice(), "a larger group must sort earlier");
	assert_eq!(&one.as_slice()[..8], &[0xffu8; 8], "a group with no window complements the sentinel to all ones");
	assert_eq!(&one.as_slice()[8..GroupId::WIDTH], &encode_u128_asc(u128::MAX - 1)[..]);
}

#[test]
fn a_suffix_survives_the_round_trip_for_every_scalar_width() {
	let row = Asc(RowNumber(0xdead_beef));
	assert_eq!(Asc::<RowNumber>::from_suffix_bytes(&row.to_suffix_bytes()), Some(row));

	let byte = Asc(9u8);
	assert_eq!(Asc::<u8>::from_suffix_bytes(&byte.to_suffix_bytes()), Some(byte));

	let blob = Asc([7u8; 16]);
	assert_eq!(<Asc<[u8; 16]>>::from_suffix_bytes(&blob.to_suffix_bytes()), Some(blob));

	assert_eq!(<()>::from_suffix_bytes(&().to_suffix_bytes()), Some(()));
}

#[test]
fn a_suffix_of_the_wrong_width_is_refused_rather_than_padded() {
	assert_eq!(Asc::<RowNumber>::from_suffix_bytes(&[0, 0, 0, 1]), None);
	assert_eq!(Asc::<RowNumber>::from_suffix_bytes(&[0; 9]), None);
	assert_eq!(Asc::<u8>::from_suffix_bytes(&[]), None);
	assert_eq!(<()>::from_suffix_bytes(&[0]), None);
}

#[test]
fn the_suffix_encoding_preserves_the_ascending_order_of_its_values() {
	let mut encoded: Vec<Vec<u8>> = [0u64, 1, 255, 256, u64::MAX - 1, u64::MAX]
		.into_iter()
		.map(|row| Asc(RowNumber(row)).to_suffix_bytes())
		.collect();
	let sorted = {
		let mut copy = encoded.clone();
		copy.sort();
		copy
	};
	assert_eq!(encoded, sorted);
	encoded.dedup();
	assert_eq!(encoded.len(), 6, "distinct rows must encode distinctly");
}

#[test]
fn a_keyspace_addresses_its_own_id_and_not_a_neighbouring_one() {
	let key = typed_key::<JoinLeft>(GroupId::hashed(Hash128(3)), &Asc(RowNumber(5)));
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice()).unwrap();
	assert_eq!(group, GroupId::hashed(Hash128(3)));
	assert_eq!(keyspace, JoinLeft::ID);
	assert_eq!(suffix, encode_u64_asc(5).to_vec());
}

fn partitioned_entries() -> Vec<PartitionedRowTtlEntryKey> {
	let mut keys = Vec::new();
	for partition in [&[1u8][..], &[1, 0], &[1, 0, 0xff], &[1, 1], &[2], &[9; 40]] {
		for due in [0i64, 1, i64::MAX] {
			for row in [0u64, 7, u64::MAX] {
				keys.push(PartitionedRowTtlEntryKey {
					partition: Asc(Partition::from_encoded(partition)),
					due: Asc(DateTime::from_nanos(due)),
					first_row: Asc(RowNumber(row)),
				});
			}
		}
	}
	keys
}

#[test]
fn a_lower_prefix_of_a_variable_length_suffix_admits_exactly_the_keys_at_or_after_it() {
	let keys = partitioned_entries();
	for key in &keys {
		let bytes = key.to_suffix_bytes();
		for len in 0..=bytes.len() {
			let prefix = &bytes[..len];
			let bound = PartitionedRowTtlEntryKey::from_suffix_prefix(prefix, 0x00)
				.expect("a lower prefix must always translate");
			for other in &keys {
				// a cut inside the partition bytes must never admit a key below the cut or drop one
				// above it.
				assert_eq!(
					other.to_suffix_bytes() >= bound.to_suffix_bytes(),
					other.to_suffix_bytes().as_slice() >= prefix,
					"prefix {prefix:02x?} against {other:?}"
				);
			}
		}
	}
}

#[test]
fn an_upper_prefix_that_ends_on_a_column_admits_every_key_that_extends_it() {
	let keys = partitioned_entries();
	for key in &keys {
		let bytes = key.to_suffix_bytes();
		let partition_len = bytes.len() - 16;
		for len in [0, partition_len, partition_len + 3, partition_len + 8, partition_len + 12, bytes.len()] {
			let prefix = &bytes[..len];
			let bound = PartitionedRowTtlEntryKey::from_suffix_prefix(prefix, 0xff)
				.expect("an upper prefix on a column edge must translate");
			for other in &keys {
				let encoded = other.to_suffix_bytes();
				// the bound must keep every key under the prefix, otherwise a partition scan loses its
				// last rows.
				assert_eq!(
					encoded <= bound.to_suffix_bytes(),
					encoded.as_slice() < prefix || encoded.starts_with(prefix),
					"prefix {prefix:02x?} against {other:?}"
				);
			}
		}
	}
}

#[test]
fn an_upper_prefix_cut_inside_the_variable_length_column_is_refused() {
	let key = PartitionedRowTtlEntryKey {
		partition: Asc(Partition::from_encoded(&[1, 2, 3])),
		due: Asc(DateTime::from_nanos(1)),
		first_row: Asc(RowNumber(1)),
	};
	let bytes = key.to_suffix_bytes();
	// no finite key is the largest one under a cut partition, so a guess here must never be returned.
	assert_eq!(PartitionedRowTtlEntryKey::from_suffix_prefix(&bytes[..2], 0xff), None);
}

#[test]
fn a_fixed_width_prefix_pads_exactly_as_the_byte_fill_does() {
	let key = RollingAgeOutKey {
		threshold: Asc(77),
		owner: Desc(Hash128(5)),
	};
	let bytes = key.to_suffix_bytes();
	for len in 0..=bytes.len() {
		for fill in [0x00u8, 0xff] {
			let mut padded = bytes[..len].to_vec();
			padded.resize(bytes.len(), fill);
			// fixed-width keyspaces must keep the bounds they had before, otherwise their range scans
			// shift.
			assert_eq!(
				RollingAgeOutKey::from_suffix_prefix(&bytes[..len], fill),
				RollingAgeOutKey::from_suffix_bytes(&padded)
			);
		}
	}
}

#[test]
fn the_bytes_suffix_encoding_sorts_like_its_raw_bytes() {
	// Operator state is ranged by encoded bytes, so an escape of 00 / FF or a terminator that sorts unlike memcmp
	// misorders Extremum.
	let raw: Vec<Vec<u8>> = vec![
		vec![],
		vec![0x00],
		vec![0x00, 0x00],
		vec![0x00, 0xFF],
		vec![0x00, 0xFF, 0x00],
		vec![0x01],
		vec![0x01, 0x00],
		vec![0x01, 0x00, 0x00],
		vec![0x01, 0x01],
		vec![0x01, 0xFF],
		vec![0x7F, 0xFF, 0xFF],
		vec![0x80],
		vec![0xFE],
		vec![0xFE, 0x00],
		vec![0xFE, 0xFF],
	];
	let group = GroupId::hashed(Hash128(7));
	let encode = |value: &KeyBytes| {
		typed_key::<Extremum>(
			group,
			&ExtremumSuffix {
				slot: Asc(1),
				value: Asc(value.clone()),
			},
		)
		.as_slice()
		.to_vec()
	};
	let mut values: Vec<KeyBytes> =
		raw.iter().map(|bytes| KeyBytes::new(bytes.clone()).expect("a value not leading with FF")).collect();
	values.push(KeyBytes::MAX);
	let mut typed_order = values.clone();
	typed_order.sort();
	let mut byte_order = values.clone();
	byte_order.sort_by_key(|value| encode(value));
	assert_eq!(byte_order, typed_order, "memcmp of the encoded keys must order Bytes values like the typed order");
	for pair in typed_order.windows(2) {
		assert!(encode(&pair[0]) < encode(&pair[1]), "distinct values must encode strictly apart: {pair:?}");
	}
}
