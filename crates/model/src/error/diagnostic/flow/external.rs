// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::Diagnostic;

use crate::error::diagnostic::flow::flow_diagnostic;

pub fn extern_library_load_failed(path: &str, cause: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_087",
		format!("extern operator library failed to load: {}: {}", path, cause),
		"The file in the operators directory is not a flow operator this server can run. Check that it was built \
		 for this platform against this version, or remove it.",
	)
}
