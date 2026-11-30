// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, position::Line};

const BANNED: [&str; 2] = ["null", "nil"];
const FREE_CRATES: [&str; 35] = [
	"crates/allocator/",
	"crates/allocator-jemalloc/",
	"crates/benches/",
	"crates/build/",
	"crates/codec/",
	"crates/core/",
	"crates/extension/",
	"crates/filter/",
	"crates/macro/",
	"crates/macro-impl/",
	"crates/profiler/",
	"crates/remote-proxy/",
	"crates/routine-abi/",
	"crates/rql-graphql/",
	"crates/runtime/",
	"crates/sdk/",
	"crates/sqlite/",
	"crates/store/",
	"crates/store-column/",
	"crates/store-commit/",
	"crates/store-log/",
	"crates/store-multi/",
	"crates/store-operator/",
	"crates/store-single/",
	"crates/testing/",
	"crates/testing-chaos/",
	"crates/testing-flow/",
	"crates/testing-macro/",
	"crates/testing-sdk/",
	"crates/value/",
	"crates/wal/",
	"crates/wasm/",
	"crates/workspace-hack/",
	"pkg/rust/examples/",
	"pkg/rust/reifydb-node/",
];
const FREE_PATHS: [&str; 9] = [
	"rule/p2/",
	"crates/auth/src/service/",
	"crates/evaluate/tests/logic_none_truth_table.rs",
	"crates/evaluate/tests/lower/",
	"crates/routine/src/function/json/",
	"crates/routine/tests/",
	"crates/sub-flow/tests/operator/extern_c/",
	"crates/sub-server-ws/src/response.rs",
	"pkg/rust/reifydb-client/tests/ws/subscription/mod.rs",
];
const JUDGED_PATHS: [&str; 1] = ["crates/core/src/interface/catalog/"];

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_free_of_p2() {
		return Vec::new();
	}
	let mut lines = file.name_lines(&BANNED);
	lines.extend(file.text_lines(&BANNED));
	lines.sort_unstable();
	lines
}

trait Layer {
	fn is_free_of_p2(&self) -> bool;
}

impl Layer for SourceFile<'_> {
	fn is_free_of_p2(&self) -> bool {
		if self.has_any_path_part(&JUDGED_PATHS) {
			return false;
		}
		self.has_any_path_part(&FREE_CRATES) || self.has_any_path_part(&FREE_PATHS)
	}
}

#[cfg(test)]
mod tests;
