// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
	value::sumtype::SumTypeId,
};

#[derive(Debug, thiserror::Error)]
pub enum SubStoreError {
	#[error("series seal: scanned rows miss column '{column}'")]
	MissingColumnInBatch {
		column: String,
	},

	#[error("series materialization: namespace {namespace:?} missing for series {series:?}")]
	NamespaceMissing {
		namespace: NamespaceId,
		series: SeriesId,
	},

	#[error("series materialization: sum type {sumtype:?} missing for series {series:?}")]
	SumTypeMissing {
		sumtype: SumTypeId,
		series: SeriesId,
	},

	#[error("series merge: block {block:?} is cataloged but its file is missing or unreadable")]
	BlockFileMissing {
		block: ColumnBlockId,
	},
}

impl From<SubStoreError> for ValueError {
	fn from(err: SubStoreError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

impl IntoDiagnostic for SubStoreError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			SubStoreError::MissingColumnInBatch {
				column,
			} => Diagnostic {
				code: "SCOL_001".to_string(),
				rql: None,
				message: format!("series seal: scanned rows miss column '{column}'"),
				column: None,
				fragment: Fragment::None,
				label: Some("column missing in scan batch".to_string()),
				help: Some("the scan output schema must include every column named in the target schema".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			SubStoreError::NamespaceMissing {
				namespace,
				series,
			} => Diagnostic {
				code: "SCOL_003".to_string(),
				rql: None,
				message: format!("series materialization: namespace {namespace:?} missing for series {series:?}"),
				column: None,
				fragment: Fragment::None,
				label: Some("namespace not found in catalog".to_string()),
				help: Some("the series references a namespace that is no longer present; catalog may be out of sync".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			SubStoreError::SumTypeMissing {
				sumtype,
				series,
			} => Diagnostic {
				code: "SCOL_005".to_string(),
				rql: None,
				message: format!("series materialization: sum type {sumtype:?} missing for series {series:?}"),
				column: None,
				fragment: Fragment::None,
				label: Some("sum type not found in catalog".to_string()),
				help: Some("the series declares a tag whose sum type is no longer present; catalog may be out of sync".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			SubStoreError::BlockFileMissing {
				block,
			} => Diagnostic {
				code: "SCOL_007".to_string(),
				rql: None,
				message: format!("series merge: block {block:?} is cataloged but its file is missing or unreadable"),
				column: None,
				fragment: Fragment::None,
				label: Some("merge input block has no readable file".to_string()),
				help: Some("a cataloged block must keep its file until no reader can see it".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}
