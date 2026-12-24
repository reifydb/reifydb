// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
pub mod create;
pub mod drop;
pub mod eviction;
pub mod find;
pub mod get;
pub mod get_pk_id;
pub mod list;
pub mod set_pk;
pub(crate) mod shape;
pub mod update;

use reifydb_model::common::TimeSource;
use reifydb_value::error::ValueError;

use crate::store::{ringbuffer::shape::ringbuffer, time_source::read_time_source};

pub(crate) fn decode_ringbuffer_time(bytes: &EncodedCatalogRow) -> Result<TimeSource, ValueError> {
	read_time_source(
		&ringbuffer::SHAPE,
		bytes.as_slice(),
		ringbuffer::TIME_DOMAIN,
		ringbuffer::TS,
		format_args!("ringbuffer {}", ringbuffer::get_id(bytes)),
	)
}
