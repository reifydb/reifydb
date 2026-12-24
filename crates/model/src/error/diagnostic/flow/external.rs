// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, value::value_type::ValueType};

use crate::error::diagnostic::flow::flow_diagnostic;

pub fn extern_column_type_unsupported(column: &str, ty: ValueType) -> Diagnostic {
	flow_diagnostic(
		"EXTERN_001",
		format!("column '{}' of type {} cannot be passed to an extension", column, ty),
		"Extensions receive scalar columns only. Read what the extension needs from the column first, e.g., \
		 'stats::approx_percentile(d, 0.99)', and pass that instead.",
	)
}

pub fn extern_library_load_failed(path: &str, cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_087",
		format!("extern operator library failed to load: {}: {}", path, cause),
		"The file in the operators directory is not a flow operator this server can run. Check that it was built \
		 for this platform against this version, or remove it.",
	)
}
