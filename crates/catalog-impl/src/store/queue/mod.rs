// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod list;
pub(crate) mod shape;

use reifydb_model::common::TimeSource;
use reifydb_value::error::ValueError;

use crate::store::{queue::shape::queue, time_source::read_time_source};

pub(crate) fn decode_queue_time(bytes: &EncodedCatalogRow) -> Result<TimeSource, ValueError> {
	read_time_source(
		&queue::SHAPE,
		bytes.as_slice(),
		queue::TIME_DOMAIN,
		queue::TS,
		format_args!("queue {}", queue::get_id(bytes)),
	)
}
