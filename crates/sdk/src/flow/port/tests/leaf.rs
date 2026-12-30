// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::type_name, collections::HashMap, fmt::Debug, num::NonZeroUsize, ops::Bound};

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	key::encoded::EncodedKey,
	row::{layout::RowLayout, pod::EncodedPodRow},
	writer::Writer,
};
use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	flow::parameter::ParameterKind,
	interface::flow::OperatorCapability,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
	operator_with::ApplyWith,
	state::{batch::StateBatch, timer::TimerKind},
};
use reifydb_value::{
	config::ExtensionParams,
	value::{Value, dictionary::DictionaryEntryId},
};

use crate::flow::{
	operator::{context::Target, view::in_process::DictionaryValues},
	port::{
		codec::{PortDecode, PortEncode, PortLayout},
		message::decode_all,
		sample::PortSample,
		tests::{encoded, for_each_leaf, invalid},
	},
};

fn round_trips<T>()
where
	T: PortSample + PortEncode + PortDecode<'static> + PartialEq + Debug,
{
	for sample in T::samples() {
		let message = encoded(&sample).leak();
		assert_eq!(decode_all::<T>(message).unwrap(), sample, "{}", type_name::<T>());
	}
}

fn refuses_every_prefix<T>()
where
	T: PortSample + PortEncode + PortDecode<'static> + Debug,
{
	for sample in T::samples() {
		let message: &'static [u8] = encoded(&sample).leak();
		for end in 0..message.len() {
			let cut = decode_all::<T>(&message[..end]);
			assert!(cut.is_err(), "{} decoded from {end} of {} bytes", type_name::<T>(), message.len());
		}
	}
}

fn refuses_one_more_byte<T>()
where
	T: PortSample + PortEncode + PortDecode<'static> + Debug,
{
	for sample in T::samples() {
		let mut message = encoded(&sample);
		message.push(0);
		let error = decode_all::<T>(message.leak()).unwrap_err();
		assert_eq!(error, DecodeError::TrailingBytes(1), "{}", type_name::<T>());
	}
}

fn least_size_is_not_overstated<T>()
where
	T: PortSample + PortEncode + PortDecode<'static>,
{
	for sample in T::samples() {
		let written = encoded(&sample).len();
		assert!(
			written >= T::BYTES_MIN,
			"{} claims at least {} bytes and wrote {written}, so a list of it would be refused",
			type_name::<T>(),
			T::BYTES_MIN
		);
	}
}

fn collect_layout<T>(layouts: &mut Vec<(&'static str, u64)>)
where
	T: PortLayout,
{
	layouts.push((type_name::<T>(), T::LAYOUT));
}

#[test]
fn every_leaf_comes_back_equal() {
	for_each_leaf!(round_trips);
}

#[test]
fn every_leaf_cut_short_is_refused() {
	for_each_leaf!(refuses_every_prefix);
}

#[test]
fn every_leaf_with_a_byte_left_over_is_refused() {
	for_each_leaf!(refuses_one_more_byte);
}

#[test]
fn no_leaf_writes_less_than_it_claims() {
	for_each_leaf!(least_size_is_not_overstated);
}

#[test]
fn two_leaves_share_a_layout_only_when_their_bytes_are_the_same() {
	let mut layouts = Vec::new();
	for_each_leaf!(collect_layout, &mut layouts);
	let same_bytes = |name: &str| name.contains("str") || name.contains("String") || name.contains("u8");
	for (position, (left, left_layout)) in layouts.iter().enumerate() {
		for (right, right_layout) in &layouts[..position] {
			let shared = left_layout == right_layout;
			assert!(
				!shared || (same_bytes(left) && same_bytes(right)),
				"{left} and {right} share a layout"
			);
		}
	}
	assert_eq!(<&[u64]>::LAYOUT, Vec::<u64>::LAYOUT, "a slice and a vec have the same bytes");
	assert_eq!(<&str>::LAYOUT, String::LAYOUT);
	assert_eq!(<&[u8]>::LAYOUT, Vec::<u8>::LAYOUT);
	assert_ne!(Vec::<u8>::LAYOUT, String::LAYOUT, "text is checked and bytes are not");
}

#[test]
fn an_unknown_tag_is_named_with_its_place() {
	assert_eq!(decode_all::<bool>(&[2]), invalid("unknown bool tag 2 at byte 0"));
	assert_eq!(decode_all::<Option<u64>>(&[2]), invalid("unknown option tag 2 at byte 0"));
	assert_eq!(decode_all::<Bound<u64>>(&[3]), invalid("unknown bound tag 3 at byte 0"));
	assert_eq!(decode_all::<TimerKind>(&[6]), invalid("unknown timer kind tag 6 at byte 0"));
	assert_eq!(decode_all::<OperatorClass>(&[0]), invalid("unknown operator class tag 0 at byte 0"));
	assert_eq!(decode_all::<OperatorClass>(&[5]), invalid("unknown operator class tag 5 at byte 0"));
	assert_eq!(
		decode_all::<DictionaryEntryId>(&[3, 0, 0, 0]),
		invalid("unknown dictionary entry width tag 3 at byte 0")
	);
	assert_eq!(decode_all::<Target>(&256u32.to_le_bytes()), invalid("emit target 256 is no chain member"));
	assert_eq!(
		decode_all::<OperatorCapability>(&3u32.to_le_bytes()),
		invalid("unknown operator capability bit 0x3")
	);
	assert_eq!(
		decode_all::<OperatorCapability>(&8u32.to_le_bytes()),
		invalid("unknown operator capability bit 0x8")
	);
}

#[test]
fn a_parameter_kind_that_is_not_known_is_refused() {
	// Reading it as a text would switch the check of that parameter off.
	assert_eq!(decode_all::<ParameterKind>(&[7]), invalid("unknown parameter kind tag 7 at byte 0"));
	assert_eq!(decode_all::<ParameterKind>(&[6, 7]), invalid("unknown parameter kind tag 7 at byte 1"));
	assert_eq!(decode_all::<ParameterKind>(&[6, 6]), invalid("unknown parameter kind tag 6 at byte 1"));
}

#[test]
fn an_unknown_window_bit_is_refused_and_not_dropped() {
	let requirements = WindowRequirements {
		takes_window: true,
		kinds: &["tumbling"],
		domain: WindowSizeDomain::Time,
		needs: WindowNeeds::NONE,
	};
	let message = encoded(&requirements);
	let with = |position: usize, byte: u8| {
		let mut message = message.clone();
		message[position] = byte;
		decode_all::<WindowRequirements>(&message)
	};
	assert_eq!(with(1, 0x10), invalid("unknown window kind in the mask 0x10"));
	assert_eq!(with(5, 3), invalid("unknown window size domain tag 3 at byte 5"));
	assert_eq!(with(6, 4), invalid("unknown window need in the mask 0x4"));
	let unnamed = WindowRequirements {
		kinds: &["spiral"],
		..requirements
	};
	assert!(
		matches!(unnamed.encode(&mut Writer::new(&mut Vec::new())), Err(EncodeError::Serialization(_))),
		"a kind without a bit must not vanish from the descriptor"
	);
}

#[test]
fn a_row_slot_tag_past_the_last_is_refused() {
	let mut message = encoded(&RowLayout::samples()[1]);
	let last_slot = message.len() - 2;
	message[last_slot] = 4;
	let text = format!("unknown row slot tag 4 at byte {last_slot}");
	assert_eq!(decode_all::<RowLayout>(&message), invalid(&text));
}

#[test]
fn a_size_must_fit_the_platform_and_a_page_must_not_be_empty() {
	assert_eq!(decode_all::<NonZeroUsize>(&[0; 8]), invalid("size 0 where at least 1 is needed"));
	let widest = usize::try_from(u64::MAX);
	assert_eq!(decode_all::<usize>(&[0xff; 8]).ok(), widest.ok());
}

#[test]
fn text_must_be_utf8() {
	let error = decode_all::<String>(&[1, 0, 0, 0, 0xff]).unwrap_err();
	assert!(matches!(&error, DecodeError::InvalidData(text) if text.starts_with("text is not utf8")), "{error}");
}

#[test]
fn a_state_key_must_name_a_group_and_a_keyspace() {
	let message = encoded(&EncodedKey::new([1, 2, 3]));
	assert_eq!(decode_all::<GroupStateKey>(&message), invalid("state key at byte 0 names no group and keyspace"));
	let unregistered = (0..=u8::MAX).map(KeyspaceId).find(|keyspace| !keyspace.is_known()).unwrap();
	let message = encoded(&GroupStateKey::new(GroupId::ROOT, unregistered, []));
	assert!(decode_all::<GroupStateKey>(&message).is_err(), "an unknown keyspace must not pass as framed");
}

#[test]
fn a_batch_slot_without_a_real_key_is_refused() {
	let message = [&1u32.to_le_bytes()[..], &0u32.to_le_bytes(), &[0, 0]].concat();
	let error = decode_all::<StateBatch>(&message).unwrap_err();
	let refused = matches!(&error, DecodeError::InvalidData(text) if text.starts_with("state batch is not valid"));
	assert!(refused, "{error}");
}

#[test]
fn an_unknown_batch_op_or_visibility_is_refused() {
	let key = encoded(&GroupStateKey::samples()[0]);
	let slot = |op: &[u8]| [&1u32.to_le_bytes()[..], &key, &[0], op].concat();
	let place = 4 + key.len() + 1;
	assert_eq!(decode_all::<StateBatch>(&slot(&[3])), invalid(&format!("unknown batch op tag 3 at byte {place}")));
	assert_eq!(
		decode_all::<StateBatch>(&slot(&[2, 3])),
		invalid(&format!("unknown remove visibility tag 3 at byte {}", place + 1))
	);
}

#[test]
fn map_order_never_reaches_the_wire() {
	let names: Vec<String> = (0..40).map(|name| format!("name{name:02}")).collect();
	let params = |names: &mut dyn Iterator<Item = &String>| {
		let values: HashMap<String, Value> = names.map(|name| (name.clone(), Value::Int8(1))).collect();
		encoded(&ExtensionParams::new("operator", values))
	};
	assert_eq!(params(&mut names.iter()), params(&mut names.iter().rev()));

	let ids: Vec<usize> = (0..40).collect();
	let dictionary = |ids: &mut dyn Iterator<Item = &usize>| {
		let ids: Vec<usize> = ids.copied().collect();
		let entries: HashMap<_, _> =
			ids.iter().map(|id| (DictionaryEntryId::U64(*id as u64), Value::Uint64(*id as u64))).collect();
		let columns: DictionaryValues = ids.iter().map(|id| (*id, entries.clone())).collect();
		encoded(&columns)
	};
	assert_eq!(dictionary(&mut ids.iter()), dictionary(&mut ids.iter().rev()));
}

#[test]
fn a_key_that_does_not_rise_is_refused() {
	let two_params = |first: &str, second: &str| {
		let mut message = encoded("operator");
		message.extend(2u32.to_le_bytes());
		for name in [first, second] {
			message.extend(encoded(name));
			message.extend(encoded(&Value::Bool(true)));
		}
		decode_all::<ExtensionParams>(&message)
	};
	assert!(two_params("a", "b").is_ok());
	assert_eq!(two_params("b", "a"), invalid("param \"a\" is out of order"));
	assert_eq!(two_params("a", "a"), invalid("param \"a\" is out of order"), "a second value would win unseen");

	let two_columns = |first: u64, second: u64| {
		let mut message = 2u32.to_le_bytes().to_vec();
		for position in [first, second] {
			message.extend(position.to_le_bytes());
			message.extend(0u32.to_le_bytes());
		}
		decode_all::<DictionaryValues>(&message)
	};
	assert!(two_columns(1, 2).is_ok());
	assert_eq!(two_columns(2, 1), invalid("dictionary column 1 is out of order"));
	assert_eq!(two_columns(1, 1), invalid("dictionary column 1 is out of order"));

	let two_entries = |first: DictionaryEntryId, second: DictionaryEntryId| {
		let mut message = [&1u32.to_le_bytes()[..], &0u64.to_le_bytes(), &2u32.to_le_bytes()].concat();
		for id in [first, second] {
			message.extend(encoded(&id));
			message.extend(encoded(&Value::Bool(true)));
		}
		decode_all::<DictionaryValues>(&message)
	};
	assert!(two_entries(DictionaryEntryId::U8(9), DictionaryEntryId::U16(1)).is_ok(), "the width sorts first");
	assert_eq!(
		two_entries(DictionaryEntryId::U8(1), DictionaryEntryId::U8(1)),
		invalid("dictionary entry U8(1) is out of order")
	);
}

#[test]
fn an_apply_with_that_does_not_decode_is_refused() {
	let error = decode_all::<ApplyWith>(&[1, 0, 0, 0, 9]).unwrap_err();
	let refused = matches!(&error, DecodeError::InvalidData(text) if text.starts_with("apply with is not valid"));
	assert!(refused, "{error}");
}

#[test]
fn row_and_key_bytes_are_copied_as_they_are() {
	let bytes: Vec<u8> = (0..=255).collect();
	assert_eq!(&encoded(&EncodedKey::new(&bytes))[4..], bytes);
	assert_eq!(&encoded(&EncodedPodRow::new(&bytes))[4..], bytes);
}
