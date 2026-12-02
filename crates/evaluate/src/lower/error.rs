// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use datafusion_common::DataFusionError;
use reifydb_core::internal_error;
use reifydb_value::error::ValueError;

pub(crate) fn into_external(error: ValueError) -> DataFusionError {
	DataFusionError::External(Box::new(error))
}

pub(crate) fn from_datafusion(operator: &str, err: DataFusionError) -> ValueError {
	if let DataFusionError::External(inner) = err.find_root()
		&& let Some(ours) = inner.downcast_ref::<ValueError>()
	{
		return ValueError(ours.0.clone());
	}
	internal_error!("{}: datafusion: {}", operator, err)
}
