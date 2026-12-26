// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_model::interface::catalog::{
	id::object::{TableId, ViewId},
	relationship::RelationshipObject,
};
use reifydb_value::error::ValueError;

use crate::store::durability::read_durability;

const VIEW_CODE: u8 = 2;

pub(crate) fn object_code(object: RelationshipObject) -> u8 {
	match object {
		RelationshipObject::Table(id) => id.durability().to_u8(),
		RelationshipObject::View(_) => VIEW_CODE,
	}
}

pub(crate) fn read_object(number: u64, code: u8, what: impl Display) -> Result<RelationshipObject, ValueError> {
	if code == VIEW_CODE {
		return Ok(RelationshipObject::View(ViewId(number)));
	}
	Ok(RelationshipObject::Table(TableId::new(number, read_durability(code, what)?)))
}
