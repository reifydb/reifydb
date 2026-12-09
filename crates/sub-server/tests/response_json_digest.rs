// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
	row::{layout::RowLayout, view::Row},
};
use reifydb_sub_server::response::{resolve_change_json, resolve_response_json};
use reifydb_value::{
	util::hex::encode,
	value::{
		Value,
		digest::Digest,
		value_type::{ValueType, field::FieldType},
	},
};
use serde_json::{Value as JsonValue, from_str};

const ACCURACY: u32 = 10_000;

fn float_digest(values: &[f64]) -> Digest {
	let mut digest = Digest::new(ValueType::Float64, ACCURACY).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	digest
}

fn hex_of(digest: &Digest) -> JsonValue {
	JsonValue::String(format!("0x{}", encode(&digest.encode())))
}

fn digest_frame(rows: Vec<Option<Digest>>) -> Frame {
	let digest_type = ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: ACCURACY,
	};
	let column_type = match rows.iter().any(Option::is_none) {
		true => ValueType::Option(Box::new(digest_type.clone())),
		false => digest_type.clone(),
	};
	let layout = RowLayout::overlay([(
		"d".to_string(),
		FieldType {
			value_type: Some(column_type),
			..FieldType::default()
		},
	)])
	.unwrap();
	let rows = rows
		.into_iter()
		.map(|row| {
			let value = match row {
				Some(digest) => Value::Digest(Box::new(digest)),
				None => Value::none_of(digest_type.clone()),
			};
			Row::new(Default::default(), vec![value].into())
		})
		.collect();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

#[test]
fn a_json_response_writes_a_digest_cell_as_the_hex_of_its_bytes() {
	// The envelope types say Digest, so a client can decode the cell only if it holds the canonical bytes.
	let first = float_digest(&[1.0, 2.0, 100.0]);
	let second = float_digest(&[7.0]);
	let expected = [hex_of(&first), JsonValue::Null, hex_of(&second)];

	let body =
		resolve_response_json(vec![digest_frame(vec![Some(first), None, Some(second)])], false).unwrap().body;
	let parsed: JsonValue = from_str(&body).unwrap();

	let cells: Vec<JsonValue> = parsed[0]["rows"].as_array().unwrap().iter().map(|row| row["d"].clone()).collect();
	assert_eq!(cells, expected);
	assert_eq!(parsed[0]["types"]["d"]["underlying"]["id"], "Digest");
}

#[test]
fn a_json_change_writes_a_digest_cell_as_the_hex_of_its_bytes() {
	// Ephemeral subscription changes over json share the row conversion, so a live digest must arrive as bytes too.
	let digest = float_digest(&[3.0, 30.0]);
	let expected = hex_of(&digest);

	let body = resolve_change_json(vec![digest_frame(vec![Some(digest)])]).unwrap().body;
	let parsed: JsonValue = from_str(&body).unwrap();

	assert_eq!(parsed[0]["rows"][0]["d"], expected);
}
