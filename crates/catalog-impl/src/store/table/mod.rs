// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod get_pk_id;
pub mod list;
pub mod rename_declared;
pub mod set_pk;
pub mod set_row_shape;
pub(crate) mod shape;

use reifydb_model::common::TimeSource;
use reifydb_value::error::ValueError;

use crate::store::{table::shape::table, time_source::read_time_source};

pub(crate) fn decode_table_time(bytes: &EncodedCatalogRow) -> Result<TimeSource, ValueError> {
	read_time_source(
		&table::SHAPE,
		bytes.as_slice(),
		table::TIME_DOMAIN,
		table::TS,
		format_args!("table {}", table::get_id(bytes)),
	)
}
