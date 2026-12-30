// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

extern crate self as reifydb_testing;

#[cfg(feature = "engine")]
pub mod auth;
#[cfg(feature = "column")]
pub mod block_encoding;
pub mod chaos;
pub mod clock;
#[cfg(feature = "db")]
pub mod db;
#[cfg(feature = "engine")]
pub mod engine;
#[cfg(feature = "engine")]
pub mod fixture;
#[cfg(feature = "flow")]
pub mod flow;
pub mod prelude;
#[cfg(feature = "scenario")]
pub mod scenario;
#[cfg(feature = "sdk")]
pub mod sdk;

pub use reifydb_testing_core::{
	assert, crash, goldenfile, keyspace, network, per_key, result_set, run, seed, tempdir, testscript, util,
};
pub use reifydb_testing_macro::{chaos_test, test};
