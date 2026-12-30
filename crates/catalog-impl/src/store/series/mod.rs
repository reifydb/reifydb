// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod list;
pub mod shape;
pub mod update;

use reifydb_catalog_api::error::CatalogError;
use reifydb_model::{common::TimeSource, interface::catalog::series::SeriesEncoding};
use reifydb_value::error::ValueError;

use crate::store::{series::shape::series, time_source::read_time_source};

pub(crate) fn decode_series_time(bytes: &EncodedCatalogRow) -> Result<TimeSource, ValueError> {
	read_time_source(
		&series::SHAPE,
		bytes.as_slice(),
		series::TIME_DOMAIN,
		series::TS,
		format_args!("series {}", series::get_id(bytes)),
	)
}

pub(crate) fn decode_series_encoding(bytes: &EncodedCatalogRow) -> Result<Option<SeriesEncoding>, ValueError> {
	let config = series::get_encoding_config(bytes);
	match series::try_get_encoding_name(bytes) {
		None if config.is_empty() => Ok(None),
		None => Err(CatalogError::SeriesEncodingConfigCorrupt {
			name: String::new(),
			reason: "config bytes without an encoding name".to_string(),
		}
		.into()),
		Some(name) if config.is_empty() => Err(CatalogError::SeriesEncodingConfigCorrupt {
			name: name.to_string(),
			reason: "encoding name without config bytes".to_string(),
		}
		.into()),
		Some(name) => Ok(Some(SeriesEncoding {
			name: name.to_string(),
			config: config.as_bytes().to_vec(),
		})),
	}
}

#[cfg(test)]
mod tests;
