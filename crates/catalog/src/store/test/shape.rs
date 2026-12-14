// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::catalog_shape;

catalog_shape! {
	pub(crate) test {
		id: u64,
		namespace: u64,
		name: utf8,
		cases: utf8?,
		body: utf8,
	}

	pub(crate) test_namespace {
		id: u64,
		name: utf8,
	}
}
