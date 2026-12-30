// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{interface::catalog::config::ConfigKey, key::any::TaggedKey};
use reifydb_value::value::Value;
use tracing::warn;

use crate::store::config::shape::config;

pub mod set;
pub mod shape;

pub(crate) fn convert_config(multi: MultiVersionRow<TaggedKey>) -> Option<(ConfigKey, Value)> {
	let TaggedKey::ConfigStorage(stored) = &multi.key else {
		warn!("skipping unknown persisted config key");
		return None;
	};
	let config_key = stored.key;

	let value = match config::get_value(EncodedCatalogRow::view(&multi.bytes)) {
		Value::Any(inner) => *inner,
		other => other,
	};

	Some((config_key, value))
}
