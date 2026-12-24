// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_model::{interface::catalog::id::durability::Durability, internal_err};
use reifydb_value::error::ValueError;

pub(crate) fn read_durability(byte: u8, object: impl Display) -> Result<Durability, ValueError> {
	match Durability::from_u8(byte) {
		Some(durability) => Ok(durability),
		None => internal_err!(
			"catalog durability of {} does not decode: unknown durability byte {}",
			object,
			byte
		),
	}
}
