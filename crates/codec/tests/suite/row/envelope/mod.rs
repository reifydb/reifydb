// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	envelope::{
		Envelope, EnvelopeBuilder, EnvelopeError, HAS_COMMIT_VERSION, HAS_PARTITION, HAS_SHAPE_NUMBER, HAS_TIME,
	},
	pod::EncodedPodRow,
	shape::number::OperatorShapeNumber,
};
use reifydb_value::{
	factory::time::at_nanos,
	value::{datetime::DateTime, partition::Partition},
};

const ALL_FLAGS: u8 = HAS_TIME | HAS_SHAPE_NUMBER;

const SHAPE_NUMBER: OperatorShapeNumber = OperatorShapeNumber(0x0123_4567);

const STAMPED_FLAGS: u8 = ALL_FLAGS | HAS_COMMIT_VERSION | HAS_PARTITION;
const COMMIT_VERSION: u64 = 0x1122_3344_5566_7788;

fn stamped_partition() -> Partition {
	Partition::from_encoded(&u128::to_be_bytes(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10))
}

fn time() -> DateTime {
	at_nanos(33)
}

fn fixed_header_size(flags: u8) -> usize {
	// the shape number is the one 4 byte slot, so counting it at 8 would misplace every later field
	let wide = (flags & (HAS_TIME | HAS_COMMIT_VERSION)).count_ones() as usize;
	let narrow = usize::from(flags & HAS_SHAPE_NUMBER != 0);
	1 + 8 * wide + 4 * narrow
}

fn builder_for(flags: u8) -> EnvelopeBuilder {
	// every field carries a distinct value, so a mis-computed offset reads a neighbour instead of erroring
	let mut builder = EnvelopeBuilder::new();
	if flags & HAS_TIME != 0 {
		builder = builder.time(time());
	}
	if flags & HAS_SHAPE_NUMBER != 0 {
		builder = builder.shape_number(SHAPE_NUMBER);
	}
	builder
}

#[test]
fn every_flag_combination_places_each_field_where_its_flags_imply() {
	// fields sit in flag-bit order with no padding, so an absent one must shift every later field left by its width
	for flags in 0..=ALL_FLAGS {
		let row = builder_for(flags).build(b"payload");
		let envelope = Envelope::try_view(&row).expect("the builder always writes a complete header");

		assert_eq!(envelope.flags(), flags, "flags {flags:#06b}");
		assert_eq!(envelope.header_size(), fixed_header_size(flags), "flags {flags:#06b}");

		assert_eq!(envelope.time(), (flags & HAS_TIME != 0).then(time), "flags {flags:#06b}");
		assert_eq!(
			envelope.shape_number(),
			(flags & HAS_SHAPE_NUMBER != 0).then_some(SHAPE_NUMBER),
			"flags {flags:#06b}"
		);

		assert_eq!(envelope.body(), b"payload", "flags {flags:#06b}");
		assert_eq!(row.len(), envelope.header_size() + 7, "flags {flags:#06b}");
	}
}

#[test]
fn an_empty_body_leaves_the_header_intact_under_every_flag_combination() {
	// a header-only row is legal state, so body() must yield an empty slice and never underflow the range
	for flags in 0..=ALL_FLAGS {
		let row = builder_for(flags).build(&[]);
		let envelope = Envelope::try_view(&row).expect("a header-only row is complete");

		assert!(envelope.body().is_empty(), "flags {flags:#06b}");
		assert_eq!(row.len(), envelope.header_size(), "flags {flags:#06b}");
		assert_eq!(envelope.time(), (flags & HAS_TIME != 0).then(time));
		assert_eq!(envelope.shape_number(), (flags & HAS_SHAPE_NUMBER != 0).then_some(SHAPE_NUMBER));
	}
}

#[test]
fn try_view_rejects_a_buffer_shorter_than_the_header_its_own_flags_declare() {
	// without this guard a truncated row resolves its stamps out of the body, or indexes past the allocation
	let full = builder_for(ALL_FLAGS).build(b"payload").as_slice().to_vec();
	let required = fixed_header_size(ALL_FLAGS);
	assert_eq!(required, 13);

	for len in 1..required {
		let short = EncodedPodRow::new(&full[..len]);
		assert_eq!(
			Envelope::try_view(&short).unwrap_err(),
			EnvelopeError::Truncated {
				len,
				required,
			}
		);
	}

	let complete = EncodedPodRow::new(&full[..required]);
	assert!(Envelope::try_view(&complete).is_ok(), "the exact header length must be accepted");
}

#[test]
fn try_view_rejects_an_empty_buffer() {
	// an empty row carries no flags byte, so deciding the header length from offset 0 would panic
	let empty = EncodedPodRow::new(&[]);

	assert_eq!(
		Envelope::try_view(&empty).unwrap_err(),
		EnvelopeError::Truncated {
			len: 0,
			required: 1,
		}
	);
}

#[test]
fn the_join_shape_header_is_thirteen_bytes_with_a_time() {
	// a shape number plus one instant is 13 bytes, so anything larger means the 8 byte slot came back
	let timed = builder_for(HAS_SHAPE_NUMBER | HAS_TIME).build(b"row");
	let timed = Envelope::try_view(&timed).expect("header is complete");
	assert_eq!(timed.header_size(), 13);
	assert_eq!(timed.shape_number(), Some(SHAPE_NUMBER));
	assert_eq!(timed.time(), Some(time()));
}

#[test]
fn the_take_shape_header_is_nine_bytes_with_a_time() {
	// take carries only #time, so a header above 9 bytes means another field leaked into every take row
	let timed = builder_for(HAS_TIME).build(b"row");
	let timed = Envelope::try_view(&timed).expect("header is complete");
	assert_eq!(timed.header_size(), 9);
	assert_eq!(timed.shape_number(), None);
	assert_eq!(timed.time(), Some(time()));
}

#[test]
fn a_max_datetime_in_a_present_field_reads_back_as_present() {
	// the operator header spelled absence as DateTime::MAX, so presence must now ride the flag and never a value
	let row = EnvelopeBuilder::new().time(DateTime::MAX).build(b"row");
	let envelope = Envelope::try_view(&row).expect("header is complete");

	assert_eq!(envelope.time(), Some(DateTime::MAX));

	let absent = EnvelopeBuilder::new().build(b"row");
	let absent = Envelope::try_view(&absent).expect("a bare flags byte is a complete header");
	assert_eq!(absent.time(), None);
}

#[test]
fn a_body_round_trips_byte_for_byte() {
	// the envelope must stay transparent to its payload, since any byte it eats or shifts is state lost on flush
	let payload: Vec<u8> = (0..=255).collect();

	let bare = EnvelopeBuilder::new().build(&payload);
	let bare = Envelope::try_view(&bare).expect("a bare flags byte is a complete header");
	assert_eq!(bare.header_size(), 1);
	assert_eq!(bare.body(), payload.as_slice());

	let stamped = builder_for(ALL_FLAGS).build(&payload);
	let stamped = Envelope::try_view(&stamped).expect("header is complete");
	assert_eq!(stamped.body(), payload.as_slice());
	assert_eq!(stamped.time(), Some(time()));
}

#[test]
fn a_body_that_opens_with_flag_bytes_is_never_read_as_a_header() {
	// the leading flags byte alone fixes the header, so payload bytes that look like flags must not extend it
	let payload = [0xFFu8; 40];

	let row = EnvelopeBuilder::new().time(time()).build(&payload);
	let envelope = Envelope::try_view(&row).expect("header is complete");

	assert_eq!(envelope.header_size(), 9);
	assert_eq!(envelope.body(), payload.as_slice());
	assert_eq!(envelope.time(), Some(time()));
}

fn stamped_builder_for(flags: u8) -> EnvelopeBuilder {
	// the commit version and partition carry values no other field holds, so a shifted read is caught
	let mut builder = builder_for(flags & ALL_FLAGS);
	if flags & HAS_COMMIT_VERSION != 0 {
		builder = builder.commit_version(COMMIT_VERSION);
	}
	if flags & HAS_PARTITION != 0 {
		builder = builder.partition(stamped_partition());
	}
	builder
}

#[test]
fn every_combination_with_commit_version_and_partition_places_each_field_where_its_flags_imply() {
	// the partition is 2 length bytes plus 16, otherwise a header sized at 8 per flag reads the body as partition
	assert_eq!(stamped_builder_for(STAMPED_FLAGS).build(&[]).len(), 39);
	for flags in 0..=STAMPED_FLAGS {
		let row = stamped_builder_for(flags).build(b"payload");
		let envelope = Envelope::try_view(&row).expect("the builder always writes a complete header");
		let partition = if flags & HAS_PARTITION != 0 {
			18
		} else {
			0
		};

		assert_eq!(envelope.flags(), flags, "flags {flags:#08b}");
		assert_eq!(envelope.header_size(), fixed_header_size(flags) + partition, "flags {flags:#08b}");

		assert_eq!(envelope.time(), (flags & HAS_TIME != 0).then(time), "flags {flags:#08b}");
		assert_eq!(
			envelope.shape_number(),
			(flags & HAS_SHAPE_NUMBER != 0).then_some(SHAPE_NUMBER),
			"flags {flags:#08b}"
		);
		assert_eq!(
			envelope.commit_version(),
			(flags & HAS_COMMIT_VERSION != 0).then_some(COMMIT_VERSION),
			"flags {flags:#08b}"
		);
		assert_eq!(
			envelope.partition(),
			(flags & HAS_PARTITION != 0).then(stamped_partition),
			"flags {flags:#08b}"
		);

		assert_eq!(envelope.body(), b"payload", "flags {flags:#08b}");
		assert_eq!(row.len(), envelope.header_size() + 7, "flags {flags:#08b}");
	}
}

#[test]
fn try_view_rejects_a_buffer_cut_inside_the_partition_field() {
	// the partition bytes are header too, so a row cut inside them must never read body bytes as a stamp
	let full = stamped_builder_for(STAMPED_FLAGS).build(b"payload").as_slice().to_vec();
	let length_end = 23;
	let required = 39;

	for len in length_end - 2..required {
		// a row cut inside the length must ask for the length only, otherwise it reads a length from body bytes
		let required = if len < length_end {
			length_end
		} else {
			required
		};
		let short = EncodedPodRow::new(&full[..len]);
		assert_eq!(
			Envelope::try_view(&short).unwrap_err(),
			EnvelopeError::Truncated {
				len,
				required,
			}
		);
	}

	let complete = EncodedPodRow::new(&full[..required]);
	let envelope = Envelope::try_view(&complete).expect("the exact header length must be accepted");
	assert_eq!(envelope.partition(), Some(stamped_partition()));
	assert!(envelope.body().is_empty());
}
