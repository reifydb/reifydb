// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use reifydb_value::value::value_type::ValueType;

use super::Reader;
use crate::{
	error::DecodeError,
	tag::{TypeTag, ValueKind},
};

const LIST: TypeTag = TypeTag::new(ValueKind::List, false);
const TUPLE: TypeTag = TypeTag::new(ValueKind::Tuple, false);

fn decode_two_bytes(runs: &Cell<usize>, r: &mut Reader) -> Result<ValueType, DecodeError> {
	// Stands in for a type decoder: takes two bytes and names the first, so a wrong hit shows as a wrong name.
	runs.set(runs.get() + 1);
	let bytes = r.take(2)?;
	Ok(ValueType::enum_named(format!("type_{}", bytes[0])))
}

#[test]
fn a_type_seen_again_is_taken_from_memory_and_the_reader_moves_as_far() {
	// Without the memory every repeated nested type is built and looked up again under the global type lock.
	let bytes = [7, 0, 7, 0, 9];
	let runs = Cell::new(0);
	let mut r = Reader::new(&bytes);

	let first = r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	assert_eq!(r.offset(), 2);
	let again = r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();

	assert_eq!(runs.get(), 1, "the second sight of the same bytes must not run the decoder");
	assert_eq!(again, first);
	assert_eq!(r.offset(), 4, "a hit must move the reader exactly as far as the decoder did");
	assert_eq!(r.u8().unwrap(), 9, "the byte after the type must be the next one read");
}

#[test]
fn other_bytes_and_the_same_bytes_under_another_tag_are_decoded_in_full() {
	// A list and a tuple can share their child bytes, so a hit across tags would hand back the wrong type.
	let bytes = [7, 0, 8, 0, 7, 0];
	let runs = Cell::new(0);
	let mut r = Reader::new(&bytes);

	let seven = r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	let eight = r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	let seven_as_tuple = r.remembered(TUPLE, |r| decode_two_bytes(&runs, r)).unwrap();

	assert_eq!(runs.get(), 3, "neither other bytes nor another tag may be a hit");
	assert_ne!(seven, eight);
	assert_eq!(seven_as_tuple, seven, "the stand-in decoder names by the first byte only");
	assert!(r.is_empty());
}

#[test]
fn a_type_seen_again_deeper_than_before_is_decoded_in_full() {
	// A type that fit at depth one can pass the nesting limit further down, so a deeper hit would skip that
	// refusal.
	let bytes = [7, 0, 7, 0, 7, 0];
	let runs = Cell::new(0);
	let mut r = Reader::new(&bytes);

	r.nested(|r| r.remembered(LIST, |r| decode_two_bytes(&runs, r))).unwrap();
	r.nested(|r| r.nested(|r| r.remembered(LIST, |r| decode_two_bytes(&runs, r)))).unwrap();
	assert_eq!(runs.get(), 2, "a deeper sight must run the decoder, which is where the depth is checked");

	r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	assert_eq!(runs.get(), 2, "a sight no deeper than the first must be a hit");
	assert!(r.is_empty());
}

#[test]
fn a_decode_that_failed_is_not_remembered() {
	// A remembered failure would turn the next good sight of those bytes into a type nobody decoded.
	let bytes = [7, 0, 7, 0];
	let runs = Cell::new(0);
	let mut r = Reader::new(&bytes);

	let refused = r.remembered(LIST, |r| {
		decode_two_bytes(&runs, r)?;
		Err(DecodeError::TrailingBytes(1))
	});
	assert!(refused.is_err());
	r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	assert_eq!(runs.get(), 2, "the bytes after a failed decode must be decoded, never taken from memory");
}

#[test]
fn the_newest_eight_types_are_remembered_and_a_ninth_pushes_out_the_oldest() {
	// A memory without a bound grows with a hostile value; one that forgets the newest misses the common repeats.
	let mut bytes: Vec<u8> = (0..9u8).flat_map(|name| [name, 0]).collect();
	bytes.extend((1..9u8).flat_map(|name| [name, 0]));
	bytes.extend([0, 0]);
	let runs = Cell::new(0);
	let mut r = Reader::new(&bytes);

	for _ in 0..9 {
		r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	}
	assert_eq!(runs.get(), 9);
	for _ in 1..9 {
		r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	}
	assert_eq!(runs.get(), 9, "the eight newest types must all be hits");
	r.remembered(LIST, |r| decode_two_bytes(&runs, r)).unwrap();
	assert_eq!(runs.get(), 10, "the oldest of nine must have been pushed out");
	assert!(r.is_empty());
}
