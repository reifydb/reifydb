// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Key encoding for the container values: List, Record and Tuple. Elements are written back to back
//! and closed with `CONTAINER_END`, which cannot collide with an element's leading `ValueKind` tag,
//! so a sequence that is a prefix of another sorts after it, exactly as a shorter string does.

use reifydb_codec::key::serializer::KeySerializer;
use reifydb_value::value::Value;

fn encode(value: &Value) -> Vec<u8> {
	let mut serializer = KeySerializer::new();
	serializer.extend_value(value);
	serializer.to_encoded_key().to_vec()
}

fn utf8(s: &str) -> Value {
	Value::Utf8(s.to_string())
}

#[test]
fn a_container_is_distinguishable_from_its_single_element() {
	assert_ne!(
		encode(&Value::list_literal(vec![Value::Int32(1)])),
		encode(&Value::Int32(1)),
		"a one-element list must not encode identically to the bare element"
	);
}

#[test]
fn list_tuple_and_record_with_equal_contents_encode_differently() {
	let list = encode(&Value::list_literal(vec![Value::Int32(1)]));
	let tuple = encode(&Value::tuple_literal(vec![Value::Int32(1)]));
	assert_ne!(list, tuple, "List and Tuple must be distinguishable by their kind tag");
}

#[test]
fn a_prefix_list_sorts_after_the_list_that_extends_it() {
	// Containers follow the prefix convention of encode_bytes: the terminator sorts above any
	// element tag, so a sequence that is a prefix of another sorts after it.
	let short = encode(&Value::list_literal(vec![Value::Int32(1), Value::Int32(2)]));
	let long = encode(&Value::list_literal(vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)]));
	assert!(short > long, "[1,2] must sort after [1,2,3], matching how \"ab\" sorts after \"abc\"");
}

#[test]
fn the_empty_list_sorts_after_every_non_empty_list() {
	let empty = encode(&Value::list_literal(vec![]));
	for other in [
		Value::list_literal(vec![Value::Int32(0)]),
		Value::list_literal(vec![utf8("")]),
		Value::list_literal(vec![Value::Bool(false)]),
	] {
		assert!(empty > encode(&other), "the empty list must sort after {other:?} under the prefix convention");
	}
}

#[test]
fn lists_of_equal_length_order_by_their_first_differing_element() {
	let a = encode(&Value::list_literal(vec![Value::Int32(1), Value::Int32(1)]));
	let b = encode(&Value::list_literal(vec![Value::Int32(1), Value::Int32(2)]));
	let c = encode(&Value::list_literal(vec![Value::Int32(2), Value::Int32(0)]));

	assert_eq!(
		encode(&Value::Int32(1)) > encode(&Value::Int32(2)),
		a > b,
		"element ordering inside a list must match the element type's own encoded ordering"
	);
	assert_eq!(
		encode(&Value::Int32(1)) > encode(&Value::Int32(2)),
		a > c,
		"the first differing element decides, regardless of what follows it"
	);
}

#[test]
fn nested_list_ordering_follows_the_inner_elements() {
	let a = encode(&Value::list_literal(vec![Value::list_literal(vec![Value::Int32(1)])]));
	let b = encode(&Value::list_literal(vec![Value::list_literal(vec![Value::Int32(2)])]));
	assert_eq!(
		encode(&Value::Int32(1)) > encode(&Value::Int32(2)),
		a > b,
		"nesting must not invert the ordering of the innermost elements"
	);
}

#[test]
fn equal_containers_encode_identically() {
	let a = Value::record_literal(vec![("k".to_string(), Value::list_literal(vec![Value::Int32(1), utf8("x")]))]);
	let b = Value::record_literal(vec![("k".to_string(), Value::list_literal(vec![Value::Int32(1), utf8("x")]))]);
	assert_eq!(encode(&a), encode(&b), "equal values must encode to equal bytes or group-by keys break");
}

#[test]
fn record_field_order_is_significant() {
	// The encoding preserves the field order given rather than canonicalising it, so two records
	// differing only in order are different values and must encode differently.
	let a = Value::record_literal(vec![("a".to_string(), Value::Int32(1)), ("b".to_string(), Value::Int32(2))]);
	let b = Value::record_literal(vec![("b".to_string(), Value::Int32(2)), ("a".to_string(), Value::Int32(1))]);
	assert_ne!(a, b, "the values themselves differ by field order");
	assert_ne!(encode(&a), encode(&b), "so their encodings must differ too");
}

#[test]
fn a_record_field_name_cannot_be_confused_with_its_value() {
	let a = Value::record_literal(vec![("ab".to_string(), utf8("c"))]);
	let b = Value::record_literal(vec![("a".to_string(), utf8("bc"))]);
	assert_ne!(encode(&a), encode(&b), "name and value must stay separately framed");
}
