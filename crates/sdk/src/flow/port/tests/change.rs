// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::DecodeError,
	row::{
		shape::{RowFamily, RowShape, RowShapeField},
		view::{Row, RowBase},
	},
	writer::Writer,
};
use reifydb_model::interface::change::{Change, ChangeOrigin, Diff};
use reifydb_value::value::{Value, row_number::RowNumber, value_type::ValueType};

use crate::flow::port::{
	codec::PortEncode,
	message::decode_all,
	sample::{
		PortSample,
		change::{origins, plain_row},
	},
	tests::{encoded, invalid},
};

const INSERT: u8 = 1;
const UPDATE: u8 = 2;
const NO_ORIGIN: u8 = 0;

fn assert_same_rows(left: &[Row], right: &[Row]) {
	// row equality looks at the values only, so a lost row number or base stays unseen there
	assert_eq!(left.len(), right.len());
	for (left, right) in left.iter().zip(right) {
		assert_eq!(left.overlay(), right.overlay());
		assert_eq!(left.bases().len(), right.bases().len());
		for (position, (left_base, right_base)) in (0..=u8::MAX).zip(left.bases().iter().zip(right.bases())) {
			assert_eq!(left.row_number(position), right.row_number(position));
			assert_eq!(left_base.bytes(), right_base.bytes());
			assert_eq!(left_base.shape(), right_base.shape());
		}
	}
}

fn assert_same_diff(left: &Diff, right: &Diff) {
	match (left, right) {
		(
			Diff::Insert {
				post: left,
				origin: left_origin,
			},
			Diff::Insert {
				post: right,
				origin: right_origin,
			},
		)
		| (
			Diff::Remove {
				pre: left,
				origin: left_origin,
			},
			Diff::Remove {
				pre: right,
				origin: right_origin,
			},
		) => {
			assert_same_rows(left, right);
			assert_eq!(left_origin, right_origin);
		}
		(
			Diff::Update {
				pre,
				post,
				origin,
			},
			Diff::Update {
				pre: right_pre,
				post: right_post,
				origin: right_origin,
			},
		) => {
			assert_same_rows(pre, right_pre);
			assert_same_rows(post, right_post);
			assert_eq!(origin, right_origin);
		}
		_ => panic!("{left:?} came back as {right:?}"),
	}
}

#[test]
fn a_change_keeps_every_row_number_base_and_shape() {
	let mut rows = 0;
	for change in Change::samples() {
		let decoded: Change = decode_all(&encoded(&change)).unwrap();
		assert_eq!(decoded.origin, change.origin);
		assert_eq!(decoded.version, change.version);
		assert_eq!(decoded.changed_at, change.changed_at);
		assert_eq!(decoded.diffs.len(), change.diffs.len());
		for (left, right) in change.diffs.iter().zip(&decoded.diffs) {
			assert_same_diff(left, right);
			rows += 1;
		}
	}
	assert!(rows > 0, "the samples must hold diffs");
}

#[test]
fn a_diff_alone_keeps_every_row_number_base_and_shape() {
	for diff in Diff::samples() {
		assert_same_diff(&diff, &decode_all(&encoded(&diff)).unwrap());
	}
}

#[test]
fn every_origin_keeps_its_object_and_its_durability() {
	for origin in origins() {
		assert_eq!(decode_all::<ChangeOrigin>(&encoded(&origin)), Ok(origin));
	}
	assert_eq!(decode_all::<ChangeOrigin>(&[8; 9]), invalid("unknown change origin tag 8 at byte 0"));
	let table = [&[1][..], &1u64.to_le_bytes(), &[2]].concat();
	assert_eq!(decode_all::<ChangeOrigin>(&table), invalid("unknown durability tag 2 at byte 9"));
}

#[test]
fn a_shape_crosses_once_and_is_shared_after() {
	let diff = |count: u64| Diff::insert((0..count).map(|number| plain_row(number, 1)).collect::<Vec<_>>());
	let (one, two) = (encoded(&diff(1)).len(), encoded(&diff(2)).len());
	let row = 4 + 4 + 8 + 4 + plain_row(0, 1).bases()[0].bytes().len() + 4;
	assert_eq!(two - one, row, "the second row must name the shape and not repeat it");
	let Diff::Insert {
		post,
		..
	} = decode_all(&encoded(&diff(2))).unwrap()
	else {
		panic!("an insert came back as another diff");
	};
	let fields = |row: usize| post[row].bases()[0].shape().fields().as_ptr();
	assert_eq!(fields(0), fields(1), "one decoded shape must serve both rows");
}

struct Forged(Vec<u8>);

impl Forged {
	fn with_shape(field: RowShapeField) -> Self {
		let mut message = 1u32.to_le_bytes().to_vec();
		message.push(RowFamily::Pod as u8);
		vec![field].encode(&mut Writer::new(&mut message)).unwrap();
		Self(message)
	}

	fn rows(mut self, kind: u8) -> Self {
		self.0.extend([kind, NO_ORIGIN]);
		self
	}

	fn count(mut self, count: u32) -> Self {
		self.0.extend(count.to_le_bytes());
		self
	}

	fn base(mut self, shape: u32, bytes: &[u8]) -> Self {
		self.0.extend(shape.to_le_bytes());
		self.0.extend(9u64.to_le_bytes());
		bytes.encode(&mut Writer::new(&mut self.0)).unwrap();
		self
	}

	fn decode(self) -> Result<Diff, DecodeError> {
		decode_all(&self.0)
	}
}

fn int4() -> RowShapeField {
	RowShape::new(RowFamily::Pod, vec![RowShapeField::of("a", ValueType::Int32)]).fields()[0].clone()
}

#[test]
fn a_row_shorter_than_its_shape_is_an_error() {
	let row = |bytes: &[u8]| {
		Forged::with_shape(int4()).rows(INSERT).count(1).count(1).base(0, bytes).count(0).decode()
	};
	assert!(row(&[1, 7, 0, 0, 0]).is_ok());
	assert_eq!(row(&[1, 7, 0, 0]), invalid("row holds 4 bytes, short of the 5 static bytes of its shape"));
	assert_eq!(row(&[]), invalid("row holds 0 bytes, short of the 5 static bytes of its shape"));
}

#[test]
fn a_row_that_names_no_shape_is_an_error() {
	let row = Forged::with_shape(int4()).rows(INSERT).count(1).count(1).base(1, &[0; 5]).count(0).decode();
	assert_eq!(row, invalid("row names shape 1 of 1 shapes"));
}

#[test]
fn a_shape_field_outside_the_row_is_an_error() {
	let mut early = int4();
	early.offset = 0;
	assert_eq!(
		Forged::with_shape(early).rows(INSERT).count(0).decode(),
		invalid("shape field \"a\" spans 0..4, outside 1..4")
	);
	let mut late = int4();
	late.offset = u32::MAX;
	assert!(Forged::with_shape(late).rows(INSERT).count(0).decode().is_err());
	assert!(Forged::with_shape(int4()).rows(INSERT).count(0).decode().is_ok());
}

#[test]
fn an_uneven_update_is_an_error_and_no_panic() {
	let row = |forged: Forged| forged.count(1).base(0, &[0; 5]).count(0);
	let uneven = row(Forged::with_shape(int4()).rows(UPDATE).count(1)).count(0).decode();
	assert_eq!(uneven, invalid("update carries 1 pre rows and 0 post rows"));
	let even = row(row(Forged::with_shape(int4()).rows(UPDATE).count(1)).count(1)).decode();
	assert!(even.is_ok(), "{even:?}");
}

#[test]
fn an_unknown_diff_or_row_family_is_an_error() {
	let diff = Forged(0u32.to_le_bytes().to_vec()).rows(4).count(0).decode();
	assert_eq!(diff, invalid("unknown diff tag 4 at byte 4"));
	let mut family = Forged::with_shape(int4());
	family.0[4] = 0;
	assert_eq!(family.rows(INSERT).count(0).decode(), invalid("unknown row family tag 0 at byte 4"));
}

fn wide_row(bases: usize, overlay: usize) -> Vec<u8> {
	let base = |number: usize| {
		let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("a", ValueType::Int32)]);
		let row = shape.allocate_pod().freeze().into_bytes();
		RowBase::new(row, shape, RowNumber(number as u64))
	};
	let mut message = encoded(&Diff::insert(vec![Row::new(
		(0..bases.min(256)).map(base).collect(),
		vec![Value::Bool(true); overlay.min(65536)].into(),
	)]));
	let overlay_at = message.len() - overlay.min(65536) * 2 - 4;
	if overlay > 65536 {
		message[overlay_at..overlay_at + 4].copy_from_slice(&(overlay as u32).to_le_bytes());
		message.extend(encoded(&Value::Bool(true)).repeat(overlay - 65536));
	}
	if bases > 256 {
		let bases_at = overlay_at - 256 * 21 - 4;
		message[bases_at..bases_at + 4].copy_from_slice(&(bases as u32).to_le_bytes());
		let one = message[overlay_at - 21..overlay_at].to_vec();
		message.splice(overlay_at..overlay_at, one.repeat(bases - 256));
	}
	message
}

#[test]
fn a_row_wider_than_a_slot_can_name_is_an_error_and_no_panic() {
	assert!(decode_all::<Diff>(&wide_row(256, 0)).is_ok());
	assert_eq!(decode_all::<Diff>(&wide_row(257, 0)), invalid("row has 257 bases, at most 256 fit"));
	assert!(decode_all::<Diff>(&wide_row(0, 65536)).is_ok());
	assert_eq!(decode_all::<Diff>(&wide_row(0, 65537)), invalid("row has 65537 overlay values, at most 65536 fit"));
}
