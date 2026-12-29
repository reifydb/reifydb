// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{serializer::KeySerializer, sort::SortOrder, value::extend_value_with_direction};
use reifydb_value::value::{
	Value,
	enum_variant::EnumVariant,
	value_type::{ValueType, interned::Interned},
};

fn enum_key(name: &str, direction: SortOrder) -> Vec<u8> {
	let mut row = KeySerializer::new();
	extend_value_with_direction(
		&mut row,
		&Value::Enum(EnumVariant::new(Interned::of("color".to_string()), name)),
		&ValueType::enum_named("color"),
		direction,
	)
	.unwrap();
	row.finish().to_vec()
}

#[test]
fn enum_direction_keys_order_by_declared_name_in_both_directions() {
	// a key that drops the declared name ties every enum value, so a sort on an enum column keeps input order.
	assert!(enum_key("blue", SortOrder::Asc) < enum_key("red", SortOrder::Asc));
	assert!(enum_key("blue", SortOrder::Desc) > enum_key("red", SortOrder::Desc));
}
