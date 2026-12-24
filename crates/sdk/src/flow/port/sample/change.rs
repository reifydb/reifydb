// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row, RowBase},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	interface::{
		catalog::{
			flow::OperatorId,
			id::{
				buffer::{QueueId, RingBufferId, SeriesId},
				durability::Durability,
				object::{TableId, ViewId},
			},
			object::ObjectId,
			vtable::VTableId,
		},
		change::{Change, ChangeOrigin, Diff},
	},
};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::flow::{
	operator::context::Target,
	port::sample::{
		PortSample,
		value::{decimal_type, stored_values},
	},
};

impl PortSample for Target {
	fn samples() -> Vec<Self> {
		vec![Target::All, Target::Member(0), Target::Member(u8::MAX)]
	}
}

pub(crate) fn origins() -> Vec<ChangeOrigin> {
	let objects = [
		ObjectId::Table(TableId::new(1, Durability::Persistent)),
		ObjectId::Table(TableId::new(1, Durability::Volatile)),
		ObjectId::View(ViewId(2)),
		ObjectId::TableVirtual(VTableId(3)),
		ObjectId::RingBuffer(RingBufferId::new(4, Durability::Volatile)),
		ObjectId::Dictionary(DictionaryId(5)),
		ObjectId::Series(SeriesId::new(6, Durability::Volatile)),
		ObjectId::Queue(QueueId(7)),
	];
	let mut origins = vec![ChangeOrigin::Flow(OperatorId(0x0102_0304_0506_0708))];
	origins.extend(objects.map(ChangeOrigin::Object));
	origins
}

fn stored_type(value: &Value) -> ValueType {
	match value {
		Value::Decimal(_) => decimal_type(),
		value => value.get_type(),
	}
}

fn filled_row(family: RowFamily, first: u64) -> RowBase {
	let values = stored_values();
	let mut fields: Vec<_> = (0..)
		.zip(&values)
		.map(|(position, value): (u32, _)| RowShapeField::of(format!("field{position}"), stored_type(value)))
		.collect();
	fields.push(RowShapeField::new(
		"short",
		TypeConstraint::dictionary(DictionaryId(1), ValueType::Uint8, TypeSpec::bare(ValueType::Utf8)),
	));
	fields.push(RowShapeField::optional_of("missing", ValueType::Utf8));
	let shape = RowShape::new(family, fields);
	RowBase::new(filled_bytes(&shape, values), shape, RowNumber(first))
}

fn filled_bytes(shape: &RowShape, mut values: Vec<Value>) -> EncodedBytes {
	values.push(Value::dictionary_id(DictionaryEntryId::U8(200), TypeSpec::bare(ValueType::Utf8)));
	values.push(Value::none_of(ValueType::Utf8));
	match shape.family() {
		RowFamily::Pod => {
			let mut row = shape.allocate_pod();
			shape.set_values(&mut row, &values).expect("every value matches its field");
			row.freeze().into_bytes()
		}
		_ => {
			let mut row = shape.allocate_operator();
			shape.set_values(&mut row, &values).expect("every value matches its field");
			row.freeze().into_bytes()
		}
	}
}

pub(crate) fn plain_row(number: u64, value: i32) -> Row {
	let shape = RowShape::new(RowFamily::Operator, vec![RowShapeField::of("value", ValueType::Int32)]);
	let mut row = shape.allocate_operator();
	shape.set::<i32>(&mut row, 0, value);
	Row::single(RowBase::new(row.freeze().into_bytes(), shape, RowNumber(number)), Default::default())
}

fn rows() -> Vec<Row> {
	let overlay = vec![Value::Utf8("overlay".to_string()), Value::none(), Value::Int8(4)];
	vec![
		plain_row(11, -7),
		Row::new(Default::default(), overlay.clone().into()),
		Row::new(
			vec![filled_row(RowFamily::Operator, 12), filled_row(RowFamily::Pod, 13)].into(),
			overlay.into(),
		),
	]
}

impl PortSample for Diff {
	fn samples() -> Vec<Self> {
		let mut reversed = rows();
		reversed.reverse();
		vec![
			Diff::Insert {
				post: rows().into(),
				origin: None,
			},
			Diff::Update {
				pre: rows().into(),
				post: reversed.into(),
				origin: Some(ChangeOrigin::Flow(OperatorId(3))),
			},
			Diff::Remove {
				pre: rows().into(),
				origin: Some(ChangeOrigin::Object(ObjectId::View(ViewId(4)))),
			},
			Diff::Insert {
				post: Vec::new().into(),
				origin: None,
			},
		]
	}
}

impl PortSample for Change {
	fn samples() -> Vec<Self> {
		(0..).zip(origins())
			.map(|(position, origin): (usize, _)| Change {
				origin,
				diffs: Diff::samples().into_iter().take(position).collect(),
				version: ChangeVersion {
					commit: CommitVersion(8),
					source: SourceVersion(9),
				},
				changed_at: DateTime::from_nanos(10),
			})
			.collect()
	}
}
