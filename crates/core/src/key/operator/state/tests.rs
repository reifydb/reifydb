// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_value::{
	util::hash::Hash128,
	value::{partition::Partition, row_number::RowNumber},
};

use super::{EncodedKey, KeySerializer, KeyspaceId, OperatorStateKey, group_inner_prefix, is_source_watermark};
use crate::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				KEYSPACES,
				operator_queue::OPERATOR_QUEUES,
				ringbuffer::PartitionedRingbufferEntryKey,
				suffix_width_of,
				window::{GuestWindowCell, WindowCell},
			},
			state::{
				GroupStateKey,
				group::{GroupId, GroupSet},
				group_key::GroupStateRange,
				mask::{KeyspaceMask, guest_may_address, is_class_framed_inner, is_framed_inner},
				range::{
					group_data_range, group_identity_inner_range, group_identity_range,
					group_inner_range, group_range, keyspace_range, managed_key_in, node_prefix,
					node_range, ranges_of, unmanaged_key_in,
				},
			},
		},
		typed::direction::Asc,
	},
	state::typed::{SuffixBytes, typed_key},
};

const NODES: [u64; 4] = [1, 17, 300, 70_000];
const GROUPS: [u128; 8] = [1, 2, 127, 128, 1000, 100_000, 1 << 30, u128::MAX];
const DATA_KEYSPACES: [KeyspaceId; 5] = [
	KeyspaceId::ACCUMULATOR,
	KeyspaceId::EMIT,
	KeyspaceId::ROW_INDEX,
	KeyspaceId::CUSTOM_UNMANAGED,
	KeyspaceId::CUSTOM_MANAGED,
];
const IDENTITY_KEYSPACES: [KeyspaceId; 1] = [KeyspaceId::GUEST_ROW_MAPPING];

const CENSUS: [(&str, KeyspaceId, Phase); 38] = [
	("NODE_COUNTER", KeyspaceId::NODE_COUNTER, Phase::Identity),
	("SOURCE_WATERMARK", KeyspaceId::SOURCE_WATERMARK, Phase::Identity),
	("JOIN_ROW_MAPPING", KeyspaceId::JOIN_ROW_MAPPING, Phase::Identity),
	("GROUP_ROW_MAPPING", KeyspaceId::GROUP_ROW_MAPPING, Phase::Identity),
	("GUEST_ROW_MAPPING", KeyspaceId::GUEST_ROW_MAPPING, Phase::Identity),
	("ACCUMULATOR", KeyspaceId::ACCUMULATOR, Phase::Data),
	("EMIT", KeyspaceId::EMIT, Phase::Data),
	("ROW_INDEX", KeyspaceId::ROW_INDEX, Phase::Data),
	("SESSION", KeyspaceId::SESSION, Phase::Data),
	("ROLLING_META", KeyspaceId::ROLLING_META, Phase::Data),
	("ENGINE_META", KeyspaceId::ENGINE_META, Phase::Data),
	("DISTINCT_ENTRY", KeyspaceId::DISTINCT_ENTRY, Phase::Data),
	("EXTREMUM", KeyspaceId::EXTREMUM, Phase::Data),
	("JOIN_LEFT", KeyspaceId::JOIN_LEFT, Phase::Data),
	("JOIN_RIGHT", KeyspaceId::JOIN_RIGHT, Phase::Data),
	("JOIN_SCHEMA", KeyspaceId::JOIN_SCHEMA, Phase::Data),
	("RINGBUFFER_FORWARD", KeyspaceId::RINGBUFFER_FORWARD, Phase::Data),
	("RINGBUFFER_ENTRY", KeyspaceId::RINGBUFFER_ENTRY, Phase::Data),
	("GATE_VISIBILITY", KeyspaceId::GATE_VISIBILITY, Phase::Data),
	("DISTINCT_LAYOUT", KeyspaceId::DISTINCT_LAYOUT, Phase::Data),
	("WINDOW_CELL", KeyspaceId::WINDOW_CELL, Phase::Data),
	("SEAL_LEDGER", KeyspaceId::SEAL_LEDGER, Phase::Data),
	("JOIN_PUBLISHED", KeyspaceId::JOIN_PUBLISHED, Phase::Data),
	("JOIN_PIN", KeyspaceId::JOIN_PIN, Phase::Data),
	("RINGBUFFER_META", KeyspaceId::RINGBUFFER_META, Phase::Data),
	("JOIN_ROW_FORGET", KeyspaceId::JOIN_ROW_FORGET, Phase::Data),
	("GUEST_ACCUMULATOR", KeyspaceId::GUEST_ACCUMULATOR, Phase::Data),
	("PARTITIONED_RINGBUFFER_ENTRY", KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY, Phase::Data),
	("GUEST_WINDOW_CELL", KeyspaceId::GUEST_WINDOW_CELL, Phase::Data),
	("PARTITIONED_RINGBUFFER_META", KeyspaceId::PARTITIONED_RINGBUFFER_META, Phase::Data),
	("CUSTOM_UNMANAGED", KeyspaceId::CUSTOM_UNMANAGED, Phase::Data),
	("CUSTOM_MANAGED", KeyspaceId::CUSTOM_MANAGED, Phase::Data),
	("CUSTOM_MANAGED_LATEST", KeyspaceId::CUSTOM_MANAGED_LATEST, Phase::Data),
	("LOOKUP_READ", KeyspaceId::LOOKUP_READ, Phase::Data),
	("SESSION_MEMBER", KeyspaceId::SESSION_MEMBER, Phase::Data),
	("ROLLING_PANE", KeyspaceId::ROLLING_PANE, Phase::Data),
	("TAKE_ROW", KeyspaceId::TAKE_ROW, Phase::Data),
	("RINGBUFFER_NEXT_ROW", KeyspaceId::RINGBUFFER_NEXT_ROW, Phase::Data),
];

#[derive(Clone, Copy, PartialEq, Debug)]
enum Phase {
	Data,
	Identity,
}

fn declared_keyspaces() -> usize {
	let source = include_str!("mod.rs");
	let body = source
		.split("impl KeyspaceId {")
		.nth(1)
		.expect("the KeyspaceId impl block is where the constants are declared");
	let body = body.split("\n}\n").next().expect("the impl block is closed");
	body.lines()
		.filter(|line| {
			let line = line.trim_start();
			line.starts_with("pub const") && line.contains("Self(") && !line.contains("OPERATOR_QUEUE_")
		})
		.count()
}

#[test]
fn a_bare_row_number_key_is_too_short_to_be_read_as_a_framed_key() {
	let mut bare = KeySerializer::with_capacity(4);
	bare.extend_u64(7u64);
	let bare = bare.finish().as_ref().to_vec();

	assert!(
		bare.len() < group_inner_prefix(GroupId::hashed(Hash128(7))).len(),
		"a bare row number cannot span a group"
	);
	assert!(OperatorStateKey::decode_inner(&bare).is_none());
	assert!(!is_framed_inner(&bare));

	let framed = OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, 7u64.to_be_bytes());
	assert!(is_framed_inner(framed.as_slice()));
	assert!(
		!contains(&group_identity_inner_range(GroupId::hashed(Hash128(7))), framed.as_slice()),
		"the framed form must sit outside every other group's range"
	);
}

#[test]
fn the_empty_key_is_framing_because_it_sorts_below_every_group() {
	let empty: &[u8] = &[];
	assert!(is_framed_inner(empty));

	for group in GROUPS {
		let range = group_inner_range(GroupId::hashed(Hash128(group)));
		assert!(
			!contains(&range, empty),
			"the empty key must sit outside group {group}'s range, not merely be unattributed"
		);
	}
}

#[test]
fn the_empty_key_is_not_guest_framing_even_though_it_is_host_framing() {
	let empty: &[u8] = &[];
	assert!(is_framed_inner(empty));
	assert!(!is_class_framed_inner(OperatorClass::Unmanaged, empty));
	assert!(GroupStateKey::from_class_framed(OperatorClass::Unmanaged, EncodedKey::new(Vec::new())).is_none());

	assert!(is_class_framed_inner(
		OperatorClass::Unmanaged,
		unmanaged_key_in(GroupId::hashed(Hash128(3)), &[])
			.expect("an empty id fits the keyspace")
			.as_ref()
			.as_slice()
	));
	assert!(
		!is_class_framed_inner(
			OperatorClass::Unmanaged,
			OperatorStateKey::inner_encoded(GroupId::hashed(Hash128(3)), KeyspaceId::CUSTOM_UNMANAGED, [])
				.as_slice()
		),
		"a suffix narrower than its keyspace declares must be refused at the wall, or it reaches the 			 typed bucket and panics there instead"
	);
}

#[test]
fn a_keyspace_this_substrate_never_defines_is_not_framing() {
	let mut stray = KeySerializer::with_capacity(4);
	stray.extend_u64(3u64).extend_u8(0x90u8);
	assert!(!is_framed_inner(stray.finish().as_ref()));

	for keyspace in DATA_KEYSPACES.iter().chain(IDENTITY_KEYSPACES.iter()) {
		assert!(
			is_framed_inner(
				OperatorStateKey::inner_encoded(GroupId::hashed(Hash128(3)), *keyspace, []).as_slice()
			),
			"keyspace {keyspace:?} is one the substrate writes and must pass"
		);
	}
}

fn contains(range: &EncodedKeyRange, key: &[u8]) -> bool {
	let after_start = match &range.start {
		Bound::Included(start) => key >= start.as_slice(),
		Bound::Excluded(start) => key > start.as_slice(),
		Bound::Unbounded => true,
	};
	let before_end = match &range.end {
		Bound::Included(end) => key <= end.as_slice(),
		Bound::Excluded(end) => key < end.as_slice(),
		Bound::Unbounded => true,
	};
	after_start && before_end
}

fn population() -> Vec<OperatorStateKey> {
	let mut keys = Vec::new();
	for operator in NODES {
		for group in GROUPS {
			for keyspace in DATA_KEYSPACES.iter().chain(IDENTITY_KEYSPACES.iter()) {
				for coord in [0u64, 1, 999, u64::MAX] {
					keys.push(OperatorStateKey::new(
						OperatorId(operator),
						GroupId::hashed(Hash128(group)),
						*keyspace,
						coord.to_be_bytes().to_vec(),
					));
				}
			}
		}
		keys.push(OperatorStateKey::root(
			OperatorId(operator),
			KeyspaceId::NODE_COUNTER,
			b"7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU".to_vec(),
		));
	}
	keys
}

#[test]
fn a_group_range_contains_exactly_that_groups_keys() {
	let population = population();
	for operator in NODES {
		for group in GROUPS {
			let group_id = GroupId::hashed(Hash128(group));
			let range = group_range(OperatorId(operator), group_id).encode();
			for key in &population {
				let encoded = key.encode();
				let expected = key.operator.0 == operator && key.group == group_id;
				assert_eq!(
					contains(&range, encoded.as_slice()),
					expected,
					"operator {operator} group {group} range disagreed about a key of operator {} \
					 group {}",
					key.operator.0,
					key.group
				);
			}
		}
	}
}

#[test]
fn variable_length_group_ids_cannot_prefix_one_another() {
	let encodings: Vec<Vec<u8>> = GROUPS
		.iter()
		.map(|group| {
			OperatorStateKey::new(
				OperatorId(1),
				GroupId::hashed(Hash128(*group)),
				KeyspaceId::ACCUMULATOR,
				vec![],
			)
			.encode()
			.as_slice()
			.to_vec()
		})
		.collect();

	for (i, a) in encodings.iter().enumerate() {
		for (j, b) in encodings.iter().enumerate() {
			if i != j {
				assert!(
					!b.starts_with(a.as_slice()),
					"group {} encodes as a prefix of group {}",
					GROUPS[i],
					GROUPS[j]
				);
			}
		}
	}
}

#[test]
fn the_data_and_identity_ranges_partition_the_group() {
	for operator in NODES {
		for group in GROUPS {
			let group = GroupId::hashed(Hash128(group));
			let data = group_data_range(OperatorId(operator), group).encode();
			let identity = group_identity_range(OperatorId(operator), group).encode();

			for keyspace in DATA_KEYSPACES {
				let key = OperatorStateKey::new(OperatorId(operator), group, keyspace, vec![7, 7])
					.encode();
				assert!(
					contains(&data, key.as_slice()),
					"data keyspace {keyspace:?} must fall in the phase-1 range"
				);
				assert!(
					!contains(&identity, key.as_slice()),
					"data keyspace {keyspace:?} must not fall in the phase-2 range"
				);
			}

			for keyspace in IDENTITY_KEYSPACES {
				let key = OperatorStateKey::new(OperatorId(operator), group, keyspace, vec![7, 7])
					.encode();
				assert!(
					contains(&identity, key.as_slice()),
					"identity keyspace {keyspace:?} must fall in the phase-2 range"
				);
				assert!(
					!contains(&data, key.as_slice()),
					"identity keyspace {keyspace:?} must survive phase 1"
				);
			}
		}
	}
}

#[test]
fn every_declared_keyspace_names_itself_for_offline_attribution() {
	for (name, keyspace, _) in CENSUS {
		assert_eq!(
			keyspace.name(),
			name,
			"{name} ({:#04x}) does not name itself, so an offline census reports it as CUSTOM",
			keyspace.0
		);
	}

	assert_eq!(
		KeyspaceId::CUSTOM_UNMANAGED.name(),
		"CUSTOM_UNMANAGED",
		"a custom keyspace names the admission side it sits on; there is no unnamed fallback to absorb it"
	);
}

#[test]
fn every_declared_keyspace_is_distinct_framing_and_swept_by_exactly_one_phase() {
	assert_eq!(
		CENSUS.len(),
		declared_keyspaces(),
		"a keyspace was added to KeyspaceId without being added to the census, so nothing below \
		 ever looks at its byte"
	);

	let mut seen: Vec<(&str, u8)> = Vec::new();
	for (name, keyspace, phase) in CENSUS {
		if let Some((other, _)) = seen.iter().find(|(_, byte)| *byte == keyspace.0) {
			panic!("{name} and {other} both claim keyspace byte {:#04x}", keyspace.0);
		}
		seen.push((name, keyspace.0));

		assert!(
			keyspace.is_known(),
			"{name} is declared but not framing, so the sweep panics on the first row it holds"
		);

		let group = GroupId::hashed(Hash128(4));
		let key = OperatorStateKey::new(OperatorId(9), group, keyspace, vec![7, 7]).encode();
		let data = contains(&group_data_range(OperatorId(9), group).encode(), key.as_slice());
		let identity = contains(&group_identity_range(OperatorId(9), group).encode(), key.as_slice());

		assert!(data != identity, "{name} must fall in exactly one phase, not {data} and {identity}");
		assert_eq!(
			data,
			phase == Phase::Data,
			"{name} is declared {phase:?} but the phase-1 range says data={data}"
		);
		assert_eq!(
			keyspace.is_data(),
			phase == Phase::Data,
			"{name} is declared {phase:?} but is_data says {}",
			keyspace.is_data()
		);
	}
}

#[test]
fn root_entries_sit_outside_every_group_range() {
	for operator in NODES {
		let counter = OperatorStateKey::root(OperatorId(operator), KeyspaceId::NODE_COUNTER, b"mint".to_vec())
			.encode();
		for group in GROUPS {
			let range = group_range(OperatorId(operator), GroupId::hashed(Hash128(group))).encode();
			assert!(
				!contains(&range, counter.as_slice()),
				"group {group} range must not contain the root group's counter"
			);
		}
	}
}

#[test]
fn a_node_range_contains_exactly_that_nodes_keys() {
	let population = population();
	for operator in NODES {
		let range = node_range(OperatorId(operator)).encode();
		for key in &population {
			let encoded = key.encode();
			assert_eq!(
				contains(&range, encoded.as_slice()),
				key.operator.0 == operator,
				"operator {operator} range disagreed about a key of operator {}",
				key.operator.0
			);
		}
	}
}

#[test]
fn a_keyspace_range_isolates_one_keyspace_of_one_group() {
	let operator = OperatorId(17);
	let group = GroupId::hashed(Hash128(42));
	let range = keyspace_range(operator, group, KeyspaceId::EMIT).encode();

	let inside = OperatorStateKey::new(operator, group, KeyspaceId::EMIT, vec![1]).encode();
	assert!(contains(&range, inside.as_slice()));

	for other in
		[KeyspaceId::ACCUMULATOR, KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, KeyspaceId::GUEST_ROW_MAPPING]
	{
		let key = OperatorStateKey::new(operator, group, other, vec![1]).encode();
		assert!(!contains(&range, key.as_slice()), "keyspace {other:?} leaked into the emit range");
	}

	let other_group =
		OperatorStateKey::new(operator, GroupId::hashed(Hash128(43)), KeyspaceId::EMIT, vec![1]).encode();
	assert!(!contains(&range, other_group.as_slice()), "another group's emit key leaked into the range");
}

#[test]
fn encode_decode_round_trips_every_component() {
	let key = OperatorStateKey::new(
		OperatorId(0xDEAD_BEEF),
		GroupId::hashed(Hash128(123_456)),
		KeyspaceId::CUSTOM_UNMANAGED,
		vec![1, 2, 3, 4],
	);
	assert_eq!(OperatorStateKey::decode(&key.encode()), Some(key));
}

#[test]
fn keys_still_decode_as_operator_state_of_their_node() {
	let key = OperatorStateKey::new(OperatorId(9), GroupId::hashed(Hash128(4)), KeyspaceId::ACCUMULATOR, vec![1])
		.encode();

	let decoded = OperatorStateKey::decode(&key).expect("must remain decodable as its key kind");
	assert_eq!(decoded.operator, OperatorId(9));
}

#[test]
fn an_inner_key_composed_with_its_node_prefix_reproduces_the_full_key() {
	let key = OperatorStateKey::new(OperatorId(17), GroupId::hashed(Hash128(42)), KeyspaceId::EMIT, vec![9, 9]);

	let mut composed = node_prefix(OperatorId(17));
	composed.extend_from_slice(key.inner().as_slice());

	assert_eq!(composed, key.encode().as_slice(), "inner key plus operator prefix must equal the full key");
}

#[test]
fn the_root_group_range_stays_inside_its_node() {
	let range = GroupStateRange::Group(GroupId::ROOT).for_operator(OperatorId(17)).encode();

	let own = OperatorStateKey::root(OperatorId(17), KeyspaceId::NODE_COUNTER, vec![1]).encode();
	assert!(contains(&range, own.as_slice()), "the operator's own counter must be in range");

	for operator in NODES {
		if operator == 17 {
			continue;
		}
		for keyspace in [KeyspaceId::NODE_COUNTER, KeyspaceId::ACCUMULATOR] {
			let foreign =
				OperatorStateKey::new(OperatorId(operator), GroupId::ROOT, keyspace, vec![1]).encode();
			assert!(
				!contains(&range, foreign.as_slice()),
				"operator {operator} leaked into operator 17's root-group range"
			);
		}
	}
}

#[test]
fn inner_ranges_partition_the_group_like_their_full_key_counterparts() {
	let operator = OperatorId(17);
	for group in GROUPS {
		let group = GroupId::hashed(Hash128(group));
		let data = GroupStateRange::GroupData(group).for_operator(operator).encode();
		let identity = GroupStateRange::GroupIdentity(group).for_operator(operator).encode();

		for keyspace in DATA_KEYSPACES {
			let key = OperatorStateKey::new(operator, group, keyspace, vec![7]).encode();
			assert!(contains(&data, key.as_slice()));
			assert!(!contains(&identity, key.as_slice()));
		}
		for keyspace in IDENTITY_KEYSPACES {
			let key = OperatorStateKey::new(operator, group, keyspace, vec![7]).encode();
			assert!(contains(&identity, key.as_slice()));
			assert!(!contains(&data, key.as_slice()));
		}
	}
}

#[test]
fn decode_inner_round_trips_the_tail() {
	let key = OperatorStateKey::new(OperatorId(3), GroupId::hashed(Hash128(77)), KeyspaceId::EMIT, vec![4, 5, 6]);
	let inner = key.inner();
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(inner.as_slice()).expect("inner must decode");

	assert_eq!(group, GroupId::hashed(Hash128(77)));
	assert_eq!(keyspace, KeyspaceId::EMIT);
	assert_eq!(suffix, [4, 5, 6]);
}

#[test]
fn a_state_key_stays_compact_however_long_the_group_key_is() {
	let long = b"7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU\
	             So11111111111111111111111111111111111111112";
	let hashed = OperatorStateKey::new(
		OperatorId(17),
		GroupId::of(&EncodedKey::new(long)),
		KeyspaceId::ACCUMULATOR,
		vec![0; 8],
	)
	.encode();
	let short = OperatorStateKey::new(
		OperatorId(17),
		GroupId::of(&EncodedKey::new(b"g")),
		KeyspaceId::ACCUMULATOR,
		vec![0; 8],
	)
	.encode();

	assert_eq!(hashed.as_slice().len(), short.as_slice().len(), "group key length must not reach the key");
	assert!(hashed.as_slice().len() * 2 < long.len() + 8, "and must stay far below embedding the bytes");
}

#[test]
fn a_group_set_is_sorted_deduped_and_never_admits_root() {
	let two = GroupId::hashed(Hash128(2));
	let five = GroupId::hashed(Hash128(5));
	let nine = GroupId::hashed(Hash128(9));
	let set = GroupSet::new([nine, two, nine, GroupId::ROOT, five]);

	assert_eq!(set.as_slice(), &[two, five, nine]);
	assert_eq!(set.len(), 3);
	assert!(set.contains(five));
	assert!(!set.contains(GroupId::hashed(Hash128(3))));
	assert!(!set.contains(GroupId::ROOT), "the root group must be filtered out, not merely unsorted");
}

#[test]
fn an_empty_group_set_matches_nothing() {
	let set = GroupSet::new([]);

	assert!(set.is_empty());
	assert!(!set.contains(GroupId::FIRST_NON_ROOT));
}

#[test]
fn a_managed_key_is_guest_framed_in_the_managed_keyspace() {
	let group = GroupId::hashed(Hash128(3));
	let key = managed_key_in(group, b"id").expect("a two byte id fits the keyspace");
	let (decoded, keyspace, _) =
		OperatorStateKey::decode_inner(key.as_ref().as_slice()).expect("a managed key decodes");
	assert_eq!(decoded, group);
	assert_eq!(keyspace, KeyspaceId::CUSTOM_MANAGED);
	assert!(is_class_framed_inner(OperatorClass::Managed, key.as_ref().as_slice()));
	assert!(managed_key_in(group, &[0u8; 17]).is_none(), "an id wider than the suffix must be refused, not cut");
}

#[test]
fn each_class_addresses_exactly_the_keyspaces_it_owns() {
	let owned =
		|class| (0..=u8::MAX).map(KeyspaceId).filter(|id| guest_may_address(class, *id)).collect::<Vec<_>>();
	assert_eq!(owned(OperatorClass::Managed), [KeyspaceId::CUSTOM_MANAGED]);
	assert_eq!(owned(OperatorClass::Unmanaged), [KeyspaceId::CUSTOM_UNMANAGED]);
	assert_eq!(owned(OperatorClass::Nostate), Vec::<KeyspaceId>::new());
	assert_eq!(
		owned(OperatorClass::Windowed),
		[
			KeyspaceId::EMIT,
			KeyspaceId::ROW_INDEX,
			KeyspaceId::SESSION,
			KeyspaceId::ROLLING_META,
			KeyspaceId::ENGINE_META,
			KeyspaceId::SEAL_LEDGER,
			KeyspaceId::GUEST_ACCUMULATOR,
			KeyspaceId::GUEST_WINDOW_CELL,
			KeyspaceId::SESSION_MEMBER,
			KeyspaceId::ROLLING_PANE,
			KeyspaceId::GUEST_ROW_MAPPING,
			KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT,
			KeyspaceId::OPERATOR_QUEUE_FORGET_PASS,
			KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL,
			KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH,
			KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE,
		]
	);
}

#[test]
fn a_class_framed_key_must_name_an_owned_keyspace_at_its_exact_width() {
	let group = GroupId::hashed(Hash128(3));
	let at_width = |keyspace| {
		let width = suffix_width_of(keyspace).expect("every owned keyspace declares a width");
		OperatorStateKey::inner_encoded(group, keyspace, vec![0u8; width])
	};
	let managed = at_width(KeyspaceId::CUSTOM_MANAGED);
	assert!(is_class_framed_inner(OperatorClass::Managed, managed.as_slice()));
	for class in [OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed] {
		assert!(!is_class_framed_inner(class, managed.as_slice()), "{class:?} must not address a managed key");
	}
	// A queue key is not a state key, so even a windowed guest's own queue must never frame as one.
	for keyspace in (0..=u8::MAX).map(KeyspaceId).filter(|id| guest_may_address(OperatorClass::Windowed, *id)) {
		if keyspace.is_operator_queue() {
			let queue = OperatorStateKey::inner_encoded(group, keyspace, vec![0u8; 8]);
			assert!(!is_class_framed_inner(OperatorClass::Windowed, queue.as_slice()), "{keyspace:?}");
			continue;
		}
		assert!(is_class_framed_inner(OperatorClass::Windowed, at_width(keyspace).as_slice()), "{keyspace:?}");
	}
	let narrow = OperatorStateKey::inner_encoded(group, KeyspaceId::GUEST_ACCUMULATOR, []);
	assert!(!is_class_framed_inner(OperatorClass::Windowed, narrow.as_slice()));
}

#[test]
fn a_window_cell_key_round_trips_and_sorts_inside_its_operator() {
	// Without this a cell key may lose its pair on decode or leave its node range and outlive the node.
	let pair = Hash128(0xABCD_EF01);
	let group = GroupId::hashed(pair);
	let cases = [
		(typed_key::<WindowCell>(group, &()), KeyspaceId::WINDOW_CELL, 0),
		(typed_key::<GuestWindowCell>(group, &Asc([7u8; 16])), KeyspaceId::GUEST_WINDOW_CELL, 16),
	];
	for (inner, keyspace, width) in cases {
		let (decoded_group, decoded_keyspace, suffix) =
			OperatorStateKey::decode_inner(inner.as_slice()).expect("a cell key is framed");
		assert_eq!(decoded_group, group, "{keyspace:?}: the group must survive decode");
		assert_eq!(decoded_group.partition(), pair, "{keyspace:?}: the group must carry the pair");
		assert_eq!(
			decoded_group.window_id(),
			None,
			"{keyspace:?}: a cell holds one row per pair, not per window"
		);
		assert_eq!(decoded_keyspace, keyspace);
		assert_eq!(
			suffix.len(),
			width,
			"{keyspace:?}: the suffix width must match the plain accumulator keyspace"
		);
		assert_eq!(suffix_width_of(keyspace), Some(width));
		assert_eq!(OperatorStateKey::inner_encoded(group, keyspace, suffix), inner, "{keyspace:?}: re-encode");

		let full = OperatorStateKey::new(OperatorId(17), group, keyspace, suffix.to_vec());
		let encoded = full.encode();
		assert_eq!(
			OperatorStateKey::decode(&encoded),
			Some(full),
			"{keyspace:?}: the full key must round trip"
		);
		for operator in NODES {
			assert_eq!(
				contains(&node_range(OperatorId(operator)).encode(), encoded.as_slice()),
				operator == 17,
				"{keyspace:?}: operator {operator} range disagreed about a cell of operator 17"
			);
		}
		assert!(
			contains(&group_data_range(OperatorId(17), group).encode(), encoded.as_slice()),
			"{keyspace:?}: a cell must fall in the data phase of its group sweep"
		);
		assert!(
			!contains(&group_range(OperatorId(17), GroupId::window(pair, 5)).encode(), encoded.as_slice()),
			"{keyspace:?}: the sweep of one window of the pair must not reach the pair cell"
		);
	}
}

#[test]
fn a_partitioned_ring_range_keeps_the_whole_partition_in_both_bounds() {
	// A bound cut to the fixed-column width must never drop the partition bytes, otherwise the range leaves its
	// partition.
	let suffix = |partition: &[u8], row: u64| {
		PartitionedRingbufferEntryKey {
			partition: Asc(Partition::from_encoded(partition)),
			row: Asc(RowNumber(row)),
		}
		.to_suffix_bytes()
	};
	let key = |partition: &[u8], row: u64| {
		OperatorStateKey::root(OperatorId(17), KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY, suffix(partition, row))
			.encode()
	};
	let sol: &[u8] = &[0x09, 0x8c, 0x90, 0x93, 0xff, 0xff];
	let eth: &[u8] = &[0x09, 0x9a, 0x8b, 0x97, 0xff, 0xff];
	let range = GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace: KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY,
		start: Bound::Included(suffix(sol, 2)),
		end: Bound::Included(suffix(sol, 4)),
	}
	.for_operator(OperatorId(17))
	.encode();

	for row in 2..=4 {
		assert!(
			contains(&range, key(sol, row).as_slice()),
			"row {row} of the bounded partition must be in range"
		);
	}
	assert!(!contains(&range, key(sol, 1).as_slice()), "a row below the start must stay out");
	assert!(!contains(&range, key(sol, 5).as_slice()), "a row above the end must stay out");
	assert!(!contains(&range, key(eth, 3).as_slice()), "a row of another partition must stay out");
}

#[test]
fn exactly_the_ten_queue_ids_are_queues() {
	// A queue id read as state lands in resident and the typed tables; a state id read as a queue lands in the
	// queue store.
	let queues: Vec<u8> = OPERATOR_QUEUES.iter().map(|spec| spec.id.0).collect();
	assert_eq!(queues.len(), 10);
	for byte in 0..=u8::MAX {
		let keyspace = KeyspaceId(byte);
		assert_eq!(
			keyspace.is_operator_queue(),
			queues.contains(&byte),
			"keyspace {} must be a queue exactly when it is one of the ten queue ids",
			keyspace.name()
		);
	}
}

#[test]
fn every_queue_id_stays_known_and_framed_and_the_bytes_around_the_queue_block_do_not() {
	// An unknown queue id frames a pending queue row as foreign, so a range over it fails with an unframed key.
	for spec in OPERATOR_QUEUES {
		let inner = OperatorStateKey::inner_encoded(GroupId::ROOT, spec.id, vec![1u8; 8]);
		assert!(spec.id.is_known(), "{} left the catalogue but must stay known", spec.name);
		assert!(is_framed_inner(inner.as_slice()), "a {} key must read as framed", spec.name);
	}
	for byte in [KeyspaceId::LOWEST_OPERATOR_QUEUE - 1, KeyspaceId::HIGHEST_OPERATOR_QUEUE + 1] {
		let keyspace = KeyspaceId(byte);
		assert!(!keyspace.is_known(), "byte {byte:#04x} is neither registered nor a queue id");
		let inner = OperatorStateKey::inner_encoded(GroupId::ROOT, keyspace, vec![1u8; 8]);
		assert!(!is_framed_inner(inner.as_slice()), "a key under byte {byte:#04x} must not read as framed");
	}
}

#[test]
fn state_ids_fill_a_data_block_from_zero_and_a_meta_block_right_after_it() {
	// A data id past HIGHEST_DATA or a gap leaves a keyspace outside the group data range and the data mask.
	let mut state: Vec<u8> =
		KEYSPACES.iter().map(|spec| spec.id).filter(|id| !id.is_operator_queue()).map(|id| id.0).collect();
	state.sort_unstable();
	let (data, meta) = state.split_at(KeyspaceId::HIGHEST_DATA as usize + 1);
	assert_eq!(data, (0..=KeyspaceId::HIGHEST_DATA).collect::<Vec<u8>>(), "data ids must run 0..=HIGHEST_DATA");
	let highest_meta = KeyspaceId::HIGHEST_DATA + meta.len() as u8;
	assert_eq!(
		meta,
		(KeyspaceId::HIGHEST_DATA + 1..=highest_meta).collect::<Vec<u8>>(),
		"meta ids must run without a gap right after the data block"
	);
	assert_eq!(highest_meta, KeyspaceId::NODE_COUNTER.0, "the node counter must close the meta block");
	assert!(data.iter().all(|id| KeyspaceId(*id).is_data()));
	assert!(meta.iter().all(|id| !KeyspaceId(*id).is_data()));
}

#[test]
fn every_state_keyspace_owns_one_mask_bit_and_no_queue_owns_any() {
	// A state keyspace without a bit drops out of masked reads; a queue with a bit reaches resident and the typed
	// tables.
	let mut taken = 0u64;
	for spec in KEYSPACES.iter().filter(|spec| !spec.id.is_operator_queue()) {
		let bits = KeyspaceMask::of([spec.id]).bits();
		assert_eq!(bits.count_ones(), 1, "{} must own exactly one mask bit", spec.name);
		assert_eq!(taken & bits, 0, "{} shares its mask bit with another keyspace", spec.name);
		taken |= bits;
	}
	for spec in OPERATOR_QUEUES {
		assert_eq!(KeyspaceMask::of([spec.id]).bits(), 0, "{} must not own a mask bit", spec.name);
		assert!(!KeyspaceMask::all().holds(spec.id), "{} must not be held by the full mask", spec.name);
	}
}

#[test]
fn the_data_windowed_and_full_masks_each_cover_one_run_of_a_group() {
	// A keyspace id placed outside its block splits a mask into two ranges, or drops out of the mask entirely.
	let state = || KEYSPACES.iter().map(|spec| spec.id).filter(|id| !id.is_operator_queue());
	let windowed = state().filter(|id| guest_may_address(OperatorClass::Windowed, *id)).collect::<Vec<_>>();
	let data = state().filter(KeyspaceId::is_data).collect::<Vec<_>>();
	let all = state().collect::<Vec<_>>();
	for (name, mask, expected) in [
		("data", KeyspaceMask::data(), data),
		("windowed", KeyspaceMask::windowed(), windowed),
		("all", KeyspaceMask::all(), all),
	] {
		let mut expected = expected;
		expected.sort_unstable();
		assert_eq!(mask.held(), expected, "the {name} mask must hold exactly its keyspaces");
		assert_eq!(ranges_of(&[GroupId::FIRST_NON_ROOT], mask).len(), 1, "the {name} mask must be one run");
	}
}

#[test]
fn is_source_watermark_accepts_only_the_source_watermark_keyspace() {
	// The slice skip ignores these keys, so a false match would let a real state write skip its commit.
	let watermark = OperatorStateKey::encoded(OperatorId(1), GroupId::ROOT, KeyspaceId::SOURCE_WATERMARK, []);
	let counter = OperatorStateKey::encoded(OperatorId(1), GroupId::ROOT, KeyspaceId::NODE_COUNTER, []);
	let seal = OperatorStateKey::encoded(OperatorId(1), GroupId::ROOT, KeyspaceId::SEAL_LEDGER, [7]);
	assert!(is_source_watermark(&watermark), "the source watermark slot must be recognised");
	assert!(!is_source_watermark(&counter), "the keyspace next to it belongs to the operator's own state");
	assert!(!is_source_watermark(&seal), "a data keyspace of the same operator is real state");
	assert!(
		!is_source_watermark(&EncodedKey::new(b"row".to_vec())),
		"a key outside operator state is never a watermark"
	);
}
