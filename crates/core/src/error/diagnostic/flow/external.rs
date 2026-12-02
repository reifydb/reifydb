// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, value::value_type::ValueType};

use crate::error::diagnostic::flow::flow_diagnostic;
pub fn extern_abi_tag_mismatch(plugin: u32, host: u32) -> Diagnostic {
	flow_diagnostic(
		"FLOW_031",
		format!("extern operator ABI tag mismatch: plugin reports {:#06x}, host expects {:#06x}", plugin, host),
		"The extern operator library was built against a different ABI than this host. Rebuild the extern \
		 operators against the current version.",
	)
}

pub fn extern_library_not_loaded(path: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_032",
		format!("extern operator library not loaded: {}", path),
		"The extern operator shared library could not be loaded. Check that the .so exists and is readable.",
	)
}

pub fn extern_symbol_not_found(symbol: &str, cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_033",
		format!("extern operator symbol '{}' not found: {}", symbol, cause),
		"The extern operator library is missing an expected symbol. It may be built against a different ABI \
		 or be the wrong library.",
	)
}

pub fn extern_operator_not_found(operator: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_034",
		format!("extern operator '{}' not found", operator),
		"No loaded extern library provides this operator. Check the operators directory and the operator name.",
	)
}

pub fn extern_create_failed(cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_035",
		format!("failed to create extern operator: {}", cause),
		"The extern operator's create function returned an error. See the underlying cause.",
	)
}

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
		"The shared library exports the operator magic symbol but the dynamic loader rejected it. Check its \
		 dependencies and that it was built for this platform.",
	)
}
