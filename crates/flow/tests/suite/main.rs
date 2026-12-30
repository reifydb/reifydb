// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod common;
mod decode_ids;
#[cfg(feature = "runtime")]
mod extend;
#[cfg(feature = "runtime")]
mod filter;
#[cfg(feature = "runtime")]
mod map;
