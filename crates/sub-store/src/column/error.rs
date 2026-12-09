// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
	value::sumtype::SumTypeId,
};

#[derive(Debug, thiserror::Error)]
pub enum SubStoreError {
	#[error("arrow_columns_from_batches: scan output missing column '{column}'")]
	MissingColumnInBatch {
		column: String,
	},

	#[error("arrow_columns_from_batches: no batches to materialize column '{column}'")]
	NoBatchesForMaterialization {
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

	#[error("{}", time_mismatch_message(*.timed, *.present))]
	TimeMismatch {
		timed: bool,
		present: bool,
	},

	#[error("{}", partition_mismatch_message(*.partitioned, *.present))]
	PartitionMismatch {
		partitioned: bool,
		present: bool,
	},

	#[error("series merge: block {block:?} is cataloged but its file is missing or unreadable")]
	BlockFileMissing {
		block: ColumnBlockId,
	},

	#[error("series merge: arrow kernel failed: {reason}")]
	Arrow {
		reason: String,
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
				message: format!("arrow_columns_from_batches: scan output missing column '{column}'"),
				column: None,
				fragment: Fragment::None,
				label: Some("column missing in scan batch".to_string()),
				help: Some("the scan output schema must include every column named in the target schema".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			SubStoreError::NoBatchesForMaterialization {
				column,
			} => Diagnostic {
				code: "SCOL_002".to_string(),
				rql: None,
				message: format!("arrow_columns_from_batches: no batches to materialize column '{column}'"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: None,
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

			SubStoreError::TimeMismatch {
				timed,
				present,
			} => Diagnostic {
				code: "SCOL_004".to_string(),
				rql: None,
				message: time_mismatch_message(timed, present),
				column: None,
				fragment: Fragment::None,
				label: Some("#time does not match the time declaration".to_string()),
				help: Some("an object that declares a time source stamps #time on every row, and a timeless object stamps it on none".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			SubStoreError::PartitionMismatch {
				partitioned,
				present,
			} => Diagnostic {
				code: "SCOL_006".to_string(),
				rql: None,
				message: partition_mismatch_message(partitioned, present),
				column: None,
				fragment: Fragment::None,
				label: Some("#partition does not match the partition declaration".to_string()),
				help: Some("a partitioned object stamps #partition on every row, and an unpartitioned object stamps it on none".to_string()),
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

			SubStoreError::Arrow {
				reason,
			} => Diagnostic {
				code: "SCOL_008".to_string(),
				rql: None,
				message: format!("series merge: arrow kernel failed: {reason}"),
				column: None,
				fragment: Fragment::None,
				label: Some("sorting or reordering merge input rows failed".to_string()),
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}

fn time_mismatch_message(timed: bool, present: bool) -> String {
	let declaration = if timed {
		"declares a time source"
	} else {
		"declares no time source"
	};
	let presence = if present {
		"present"
	} else {
		"absent"
	};
	format!("arrow_columns_from_batches: #time is {presence} but the object {declaration}")
}

fn partition_mismatch_message(partitioned: bool, present: bool) -> String {
	let declaration = if partitioned {
		"declares a partition"
	} else {
		"declares no partition"
	};
	let presence = if present {
		"present"
	} else {
		"absent"
	};
	format!("arrow_columns_from_batches: #partition is {presence} but the object {declaration}")
}
