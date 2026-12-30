// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod list;
pub(crate) mod shape;

use reifydb_model::row::{RowSettings, Ttl};
use reifydb_value::value::duration::Duration;

use self::shape::row_settings;

pub(crate) fn encode_row_settings(settings: &RowSettings) -> EncodedCatalogRow {
	let mut row = row_settings::allocate();

	match &settings.ttl {
		Some(ttl) => {
			row_settings::set_duration(&mut row, ttl.duration);
		}
		None => {
			row_settings::set_duration(&mut row, Duration::zero());
		}
	}

	row.freeze()
}

pub(crate) fn decode_row_settings(bytes: &EncodedCatalogRow) -> Option<RowSettings> {
	let duration = row_settings::get_duration(bytes);

	let ttl = if duration.is_zero() {
		None
	} else {
		Some(Ttl {
			duration,
		})
	};

	Some(RowSettings {
		ttl,
	})
}

#[cfg(test)]
pub mod tests;
