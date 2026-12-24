// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	row::view::Row,
	writer::Writer,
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
use reifydb_value::value::{dictionary::DictionaryId, diff_type::DiffType};

use crate::flow::{
	operator::context::Target,
	port::{
		codec::{
			PortDecode, PortEncode, PortLayout, read_count,
			row::{ShapeTable, WrittenShapes, decode_rows, encode_rows},
			unknown_tag, write_count,
		},
		hash::fnv,
	},
};

const EMIT_TARGET_ALL: u32 = u32::MAX;

const ORIGIN_FLOW: u8 = 0;
const ORIGIN_TABLE: u8 = 1;
const ORIGIN_VIEW: u8 = 2;
const ORIGIN_TABLE_VIRTUAL: u8 = 3;
const ORIGIN_RING_BUFFER: u8 = 4;
const ORIGIN_DICTIONARY: u8 = 5;
const ORIGIN_SERIES: u8 = 6;
const ORIGIN_QUEUE: u8 = 7;
const DIFF_BYTES_MIN: usize = 6;

impl PortLayout for Target {
	const LAYOUT: u64 = fnv("Target");
}

impl PortEncode for Target {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		match self {
			Target::All => EMIT_TARGET_ALL,
			Target::Member(member) => u32::from(*member),
		}
		.encode(writer)
	}
}

impl PortDecode<'_> for Target {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		match reader.u32()? {
			EMIT_TARGET_ALL => Ok(Target::All),
			member => u8::try_from(member).map(Target::Member).map_err(|_| {
				DecodeError::InvalidData(format!("emit target {member} is no chain member"))
			}),
		}
	}
}

impl PortLayout for Change {
	const LAYOUT: u64 = fnv("Change");
}

impl PortEncode for Change {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let Change {
			origin,
			diffs,
			version,
			changed_at,
		} = self;
		origin.encode(writer)?;
		version.commit.0.encode(writer)?;
		version.source.0.encode(writer)?;
		changed_at.encode(writer)?;
		let shapes = WrittenShapes::of(diffs.iter().flat_map(diff_rows));
		shapes.encode(writer)?;
		write_count(diffs.len(), writer)?;
		diffs.iter().try_for_each(|diff| encode_diff(diff, &shapes, writer))
	}
}

impl PortDecode<'_> for Change {
	const BYTES_MIN: usize = 41;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let origin = PortDecode::decode(reader)?;
		let version = ChangeVersion {
			commit: CommitVersion(reader.u64()?),
			source: SourceVersion(reader.u64()?),
		};
		let changed_at = PortDecode::decode(reader)?;
		let shapes = ShapeTable::decode(reader)?;
		let count = read_count(reader, DIFF_BYTES_MIN)?;
		let mut diffs = Vec::with_capacity(count);
		for _ in 0..count {
			diffs.push(decode_diff(&shapes, reader)?);
		}
		Ok(Change {
			origin,
			diffs: diffs.into(),
			version,
			changed_at,
		})
	}
}

impl PortLayout for Diff {
	const LAYOUT: u64 = fnv("Diff");
}

impl PortEncode for Diff {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let shapes = WrittenShapes::of(diff_rows(self));
		shapes.encode(writer)?;
		encode_diff(self, &shapes, writer)
	}
}

impl PortDecode<'_> for Diff {
	const BYTES_MIN: usize = 10;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let shapes = ShapeTable::decode(reader)?;
		decode_diff(&shapes, reader)
	}
}

fn diff_rows(diff: &Diff) -> impl Iterator<Item = &Row> {
	let (pre, post): (&[Row], &[Row]) = match diff {
		Diff::Insert {
			post,
			..
		} => (&[], post),
		Diff::Update {
			pre,
			post,
			..
		} => (pre, post),
		Diff::Remove {
			pre,
			..
		} => (pre, &[]),
	};
	pre.iter().chain(post)
}

fn encode_diff(diff: &Diff, shapes: &WrittenShapes<'_>, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
	match diff {
		Diff::Insert {
			post,
			origin,
		} => {
			writer.u8(DiffType::Insert as u8);
			origin.encode(writer)?;
			encode_rows(post, shapes, writer)
		}
		Diff::Update {
			pre,
			post,
			origin,
		} => {
			writer.u8(DiffType::Update as u8);
			origin.encode(writer)?;
			encode_rows(pre, shapes, writer)?;
			encode_rows(post, shapes, writer)
		}
		Diff::Remove {
			pre,
			origin,
		} => {
			writer.u8(DiffType::Remove as u8);
			origin.encode(writer)?;
			encode_rows(pre, shapes, writer)
		}
	}
}

fn decode_diff(shapes: &ShapeTable, reader: &mut Reader<'_>) -> Result<Diff, DecodeError> {
	let offset = reader.offset();
	let tag = reader.u8()?;
	let kind = DiffType::from_u8(tag).ok_or_else(|| unknown_tag("diff", tag, offset))?;
	let origin = PortDecode::decode(reader)?;
	Ok(match kind {
		DiffType::Insert => Diff::Insert {
			post: decode_rows(shapes, reader)?,
			origin,
		},
		DiffType::Update => {
			let pre: Arc<[Row]> = decode_rows(shapes, reader)?;
			let post: Arc<[Row]> = decode_rows(shapes, reader)?;
			if pre.len() != post.len() {
				return Err(DecodeError::InvalidData(format!(
					"update carries {} pre rows and {} post rows",
					pre.len(),
					post.len()
				)));
			}
			Diff::Update {
				pre,
				post,
				origin,
			}
		}
		DiffType::Remove => Diff::Remove {
			pre: decode_rows(shapes, reader)?,
			origin,
		},
	})
}

impl PortEncode for ChangeOrigin {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let (tag, number, durability) = match self {
			ChangeOrigin::Flow(id) => (ORIGIN_FLOW, id.0, None),
			ChangeOrigin::Object(ObjectId::Table(id)) => (ORIGIN_TABLE, id.number(), Some(id.durability())),
			ChangeOrigin::Object(ObjectId::View(id)) => (ORIGIN_VIEW, id.0, None),
			ChangeOrigin::Object(ObjectId::TableVirtual(id)) => (ORIGIN_TABLE_VIRTUAL, id.0, None),
			ChangeOrigin::Object(ObjectId::RingBuffer(id)) => {
				(ORIGIN_RING_BUFFER, id.number(), Some(id.durability()))
			}
			ChangeOrigin::Object(ObjectId::Dictionary(id)) => (ORIGIN_DICTIONARY, id.0, None),
			ChangeOrigin::Object(ObjectId::Series(id)) => {
				(ORIGIN_SERIES, id.number(), Some(id.durability()))
			}
			ChangeOrigin::Object(ObjectId::Queue(id)) => (ORIGIN_QUEUE, id.0, None),
		};
		writer.u8(tag);
		number.encode(writer)?;
		if let Some(durability) = durability {
			writer.u8(durability.to_u8());
		}
		Ok(())
	}
}

impl PortDecode<'_> for ChangeOrigin {
	const BYTES_MIN: usize = 9;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		let tag = reader.u8()?;
		let number = reader.u64()?;
		let object = match tag {
			ORIGIN_FLOW => return Ok(ChangeOrigin::Flow(OperatorId(number))),
			ORIGIN_TABLE => ObjectId::Table(TableId::new(number, decode_durability(reader)?)),
			ORIGIN_VIEW => ObjectId::View(ViewId(number)),
			ORIGIN_TABLE_VIRTUAL => ObjectId::TableVirtual(VTableId(number)),
			ORIGIN_RING_BUFFER => {
				ObjectId::RingBuffer(RingBufferId::new(number, decode_durability(reader)?))
			}
			ORIGIN_DICTIONARY => ObjectId::Dictionary(DictionaryId(number)),
			ORIGIN_SERIES => ObjectId::Series(SeriesId::new(number, decode_durability(reader)?)),
			ORIGIN_QUEUE => ObjectId::Queue(QueueId(number)),
			tag => return Err(unknown_tag("change origin", tag, offset)),
		};
		Ok(ChangeOrigin::Object(object))
	}
}

fn decode_durability(reader: &mut Reader<'_>) -> Result<Durability, DecodeError> {
	let offset = reader.offset();
	let tag = reader.u8()?;
	Durability::from_u8(tag).ok_or_else(|| unknown_tag("durability", tag, offset))
}
