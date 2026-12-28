// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::config::{AcceptError, ConfigKey};
use reifydb_value::error::{IntoDiagnostic, ValueError};

use crate::error::CatalogError;

impl From<(ConfigKey, AcceptError)> for CatalogError {
	fn from((key, err): (ConfigKey, AcceptError)) -> Self {
		match err {
			AcceptError::TypeMismatch {
				expected,
				actual,
			} => CatalogError::ConfigTypeMismatch {
				key: key.to_string(),
				expected,
				actual,
			},
			AcceptError::InvalidValue(reason) => CatalogError::ConfigInvalidValue {
				key: key.to_string(),
				reason,
			},
		}
	}
}

impl From<CatalogError> for ValueError {
	fn from(err: CatalogError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
