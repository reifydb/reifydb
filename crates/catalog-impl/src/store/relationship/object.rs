// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_model::interface::catalog::{
	id::{
		buffer::{RingBufferId, SeriesId},
		object::{TableId, ViewId},
	},
	relationship::RelationshipObject,
};
use reifydb_value::error::ValueError;

use crate::store::durability::read_durability;

const VIEW_CODE: u8 = 2;
const SERIES_CODE: u8 = 3;
const SERIES_CODE_LAST: u8 = SERIES_CODE + 1;
const RINGBUFFER_CODE: u8 = 5;
const RINGBUFFER_CODE_LAST: u8 = RINGBUFFER_CODE + 1;

pub(crate) fn object_code(object: RelationshipObject) -> u8 {
	match object {
		RelationshipObject::Table(id) => id.durability().to_u8(),
		RelationshipObject::View(_) => VIEW_CODE,
		RelationshipObject::Series(id) => SERIES_CODE + id.durability().to_u8(),
		RelationshipObject::RingBuffer(id) => RINGBUFFER_CODE + id.durability().to_u8(),
	}
}

pub(crate) fn read_object(number: u64, code: u8, what: impl Display) -> Result<RelationshipObject, ValueError> {
	Ok(match code {
		VIEW_CODE => RelationshipObject::View(ViewId(number)),
		SERIES_CODE..=SERIES_CODE_LAST => {
			RelationshipObject::Series(SeriesId::new(number, read_durability(code - SERIES_CODE, what)?))
		}
		RINGBUFFER_CODE..=RINGBUFFER_CODE_LAST => {
			let durability = read_durability(code - RINGBUFFER_CODE, what)?;
			RelationshipObject::RingBuffer(RingBufferId::new(number, durability))
		}
		_ => RelationshipObject::Table(TableId::new(number, read_durability(code, what)?)),
	})
}
