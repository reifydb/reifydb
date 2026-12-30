// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, num::NonZeroUsize, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, pod::EncodedPodRow},
};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::{OperatorClass, WindowRequirements},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::{
		batch::StateBatch,
		timer::{ScannedCell, TimerKind, TimerMove},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	error::Diagnostic,
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
		value_type::ValueType,
	},
};

use crate::flow::{
	operator::{context::Target, timer::Timer, view::in_process::DictionaryValues},
	port::{
		CallInfo, GUEST_PORT_HASH, HOST_PORT_HASH, OperatorDescriptor, PortColumn, PortDictionaryOf, RangePage,
		codec::{LEAF_CODEC_VERSION, PortEncode},
		hash::{SEED, fnv, mix},
		sample::{PortSample, change::plain_row, value::stored_values},
		tests::{encoded, message::diagnostic},
	},
};

const ZERO_GROUP: &str = "000000000000000000000000000000000000000000000000";

struct Golden {
	name: &'static str,
	written: String,
	recorded: String,
}

fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn golden<T: PortEncode + ?Sized>(name: &'static str, value: &T, recorded: &str) -> Golden {
	Golden {
		name,
		written: hex(&encoded(value)),
		recorded: recorded.split_whitespace().collect(),
	}
}

fn fingerprint(text: &str) -> u64 {
	mix(SEED, fnv(text))
}

fn standard() -> Vec<Golden> {
	vec![
		golden("unit", &(), ""),
		golden("bool", &[false, true][..], "02000000 00 01"),
		golden("u32", &0x0102_0304u32, "04030201"),
		golden("u64", &0x0102_0304_0506_0708u64, "0807060504030201"),
		golden("usize", &258usize, "0201000000000000"),
		golden("non zero usize", &NonZeroUsize::MIN, "0100000000000000"),
		golden("text", "ab", "02000000 6162"),
		golden("bytes", &[0xffu8, 0][..], "02000000 ff00"),
		golden("list", &vec![1u64, 2], "02000000 0100000000000000 0200000000000000"),
		golden("none", &None::<bool>, "00"),
		golden("some", &Some(true), "01 01"),
		golden("unbounded", &Bound::<bool>::Unbounded, "00"),
		golden("included", &Bound::Included(true), "01 01"),
		golden("excluded", &Bound::Excluded(true), "02 01"),
		golden("pair", &(true, 1u32), "01 01000000"),
	]
}

fn state() -> Vec<Golden> {
	let key = GroupStateKey::new(GroupId::ROOT, KeyspaceId::EMIT, [9]);
	let key_bytes = format!("1a000000 {}", hex(key.as_slice()));
	let batch_keys: Vec<String> = (0u8..5)
		.map(|slot| hex(GroupStateKey::new(GroupId::ROOT, KeyspaceId::EMIT, [slot]).as_slice()))
		.collect();
	let batch = format!(
		"05000000
		1a000000 {} 00 00
		1a000000 {} 01 03000000 010203 01 02000000 0405
		1a000000 {} 00 02 00
		1a000000 {} 00 02 01
		1a000000 {} 00 02 02",
		batch_keys[0], batch_keys[1], batch_keys[2], batch_keys[3], batch_keys[4]
	);
	let group = GroupId::from_bytes(std::array::from_fn(|position| position as u8));
	vec![
		golden("operator id", &OperatorId(1), "0100000000000000"),
		golden("row number", &RowNumber(2), "0200000000000000"),
		golden("keyspace", &KeyspaceId(5), "05"),
		golden("keyspace mask", &KeyspaceMask::from_bits(6), "0600000000000000"),
		golden("group", &group, "000102030405060708090a0b0c0d0e0f1011121314151617"),
		golden("key", &EncodedKey::new([1, 2]), "02000000 0102"),
		golden("state key", &key, &key_bytes),
		golden("pod row", &EncodedPodRow::new(&[1, 2]), "02000000 0102"),
		golden("state batch", &StateBatch::samples()[1], &batch),
		golden("forget pass", &ForgetPassOutcome::samples()[1], "0201000000000000 01"),
	]
}

fn timers() -> Vec<Golden> {
	let cell = ScannedCell {
		group: GroupId::ROOT,
		rows: Vec::new(),
	};
	vec![
		golden("datetime", &DateTime::from_nanos(-2), "feffffffffffffff"),
		golden("timer kind", &TimerKind::samples(), "06000000 00 01 02 03 04 05"),
		golden("timer move", &TimerMove::samples()[1], "02000000 0304 01 0100000000000000 00"),
		golden("timer move after", &TimerMove::samples()[2], "02000000 0304 00 01 0200000000000000"),
		golden("scanned cell", &cell, &format!("{ZERO_GROUP} 00000000")),
		golden("timer", &Timer::samples()[2], "0500000000000000 02 03000000 010203"),
	]
}

fn values() -> Vec<Golden> {
	let column = HashMap::from([(DictionaryEntryId::U8(7), Value::Bool(true))]);
	let params = ExtensionParams::new("op", HashMap::from([("a".to_string(), Value::Bool(true))]));
	vec![
		golden("dictionary", &DictionaryId(3), "0300000000000000"),
		golden("value", &Value::Int8(3), "04 03"),
		golden("text value", &Value::Utf8("a".to_string()), "09 01000000 61"),
		golden("type constraint", &TypeConstraint::optional_of(ValueType::Int32), "46 00"),
		golden(
			"dictionary entry",
			&DictionaryEntryId::samples(),
			"05000000
			01 01
			02 0201
			04 04030201
			08 0807060504030201
			10 feffffffffffffffffffffffffffffff",
		),
		golden(
			"dictionary values",
			&DictionaryValues::from([(3, column)]),
			"01000000 0300000000000000 01000000 01 07 01 01",
		),
		golden("params", &params, "02000000 6f70 01000000 01000000 61 01 01"),
		golden("apply with", &ApplyWith::default(), "05000000 02 00000000"),
	]
}

fn descriptors() -> Vec<Golden> {
	let column = PortColumn {
		name: "a".to_string(),
		type_constraint: TypeConstraint::of(ValueType::Int8),
		description: String::new(),
		dictionary_of: Some(PortDictionaryOf {
			parameter: Some("p".to_string()),
			column: Some("d".to_string()),
		}),
	};
	vec![
		golden("operator class", &OperatorClass::samples(), "04000000 01 02 03 04"),
		golden("operator capability", &OperatorCapability::ALL, "04000000 01000000 02000000 04000000 20000000"),
		golden("window requirements", &WindowRequirements::samples()[1], "01 09000000 02 03000000"),
		golden(
			"operator sample",
			&OperatorSample::samples()[1],
			"01 0100000000000000 0200000000000000
			01 0300000000000000 0400000000000000
			01 0500000000000000
			01 0600000000000000
			01 0700000000000000
			01 0800000000000000
			01 0900000000000000
			01 0a00000000000000
			01 0b00000000000000",
		),
		golden(
			"row layout",
			&RowLayout::samples()[1],
			"04000000
			07000000 636f6c756d6e30 09 00 01 08000000 01 0900000000000000 01 0a00000000000000 01 00 02 0201
			07000000 636f6c756d6e31 18 01 00 00 00 00 01 0000
			07000000 636f6c756d6e32 18 01 00 00 00 00 02 01
			07000000 636f6c756d6e33 18 01 00 00 00 00 03 00",
		),
		golden("port column", &column, "01000000 61 04 00 00000000 01 01 01000000 70 01 01000000 64"),
	]
}

fn changes() -> Vec<Golden> {
	let table = "01000000 07 01000000 05000000 76616c7565 06 00 09000000 04000000";
	let row = "01000000 00000000 0b00000000000000 0d000000 ffffffffffffff7f 01 f9ffffff 00000000";
	let insert = Diff::insert(vec![plain_row(11, -7)]);
	let mut change = Change::samples().swap_remove(1);
	change.diffs = vec![insert.clone()].into();
	vec![
		golden("target", &Target::samples(), "03000000 ffffffff 00000000 ff000000"),
		golden("diff", &insert, &format!("{table} 01 00 01000000 {row}")),
		golden(
			"change",
			&change,
			&format!("01 0100000000000000 00
				0800000000000000 0900000000000000 0a00000000000000
				{table} 01000000 01 00 01000000 {row}"),
		),
		golden("call info", &CallInfo::samples()[1], "ffffffffffffffff 01 01 01"),
		golden("range page", &RangePage::samples()[0], "00000000 00"),
	]
}

fn errors() -> Vec<Golden> {
	let error = Diagnostic {
		code: "C".to_string(),
		message: "m".to_string(),
		fragment: Fragment::Internal {
			text: "f".into(),
		},
		notes: vec!["n".to_string()],
		..Diagnostic::default()
	};
	vec![golden(
		"diagnostic",
		&error,
		"01000000 43 00 01000000 6d 00 02 01000000 66 00 00 01000000 01000000 6e 00 00",
	)]
}

fn goldens() -> Vec<Golden> {
	[standard(), state(), timers(), values(), descriptors(), changes(), errors()].into_iter().flatten().collect()
}

#[test]
fn every_leaf_writes_the_recorded_bytes() {
	for golden in goldens() {
		assert_eq!(
			golden.written, golden.recorded,
			"the bytes of {} changed: raise LEAF_CODEC_VERSION, then record them",
			golden.name
		);
	}
}

#[test]
fn new_bytes_need_a_new_leaf_codec_version() {
	// new recorded bytes alone stay red here until someone looks at the version next to them
	let mut written: String = goldens().into_iter().map(|golden| golden.written).collect();
	written.extend(stored_values().iter().map(|value| hex(&encoded(value))));
	written.extend(TypeConstraint::samples().iter().map(|constraint| hex(&encoded(constraint))));
	written.extend(OperatorDescriptor::samples().iter().map(|descriptor| hex(&encoded(descriptor))));
	written.push_str(&hex(&encoded(&diagnostic())));
	assert_eq!(
		(LEAF_CODEC_VERSION, format!("{:#018x}", fingerprint(&written))),
		(3, "0x7350e309dc92dbc3".to_string()),
		"the wire bytes and LEAF_CODEC_VERSION must change together"
	);
}

#[test]
fn the_port_hashes_are_the_same_on_every_compiler_and_target() {
	assert_eq!(
		(format!("{HOST_PORT_HASH:#018x}"), format!("{GUEST_PORT_HASH:#018x}")),
		("0xb75150cac557af5c".to_string(), "0x0496dfce201b08fb".to_string()),
		"a port trait, a port struct or a leaf name changed, so every built guest must be rebuilt"
	);
}
