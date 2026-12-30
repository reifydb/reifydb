// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

extern crate self as reifydb_testing;

pub mod assert;
pub mod chaos;
pub mod crash;
pub mod each_path;
pub mod goldenfile;
pub mod keyspace;
pub mod network;
pub mod per_key;
pub mod prelude;
pub mod result_set;
pub mod rows;
pub mod run;
pub mod seed;
pub mod tempdir;
pub mod testscript;
pub mod util;

pub use reifydb_testing_macro::{chaos_test, test};
