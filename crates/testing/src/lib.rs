// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

extern crate self as reifydb_testing;

pub mod assert;
#[cfg(feature = "engine")]
pub mod auth;
#[cfg(feature = "column")]
pub mod block_encoding;
pub mod chaos;
pub mod clock;
pub mod crash;
#[cfg(feature = "db")]
pub mod db;
#[cfg(feature = "engine")]
pub mod engine;
#[cfg(feature = "engine")]
pub mod fixture;
#[cfg(feature = "flow")]
pub mod flow;
pub mod frame;
pub mod goldenfile;
pub mod keyspace;
pub mod network;
pub mod per_key;
pub mod prelude;
pub mod run;
#[cfg(feature = "scenario")]
pub mod scenario;
#[cfg(feature = "sdk")]
pub mod sdk;
pub mod seed;
pub mod tempdir;
pub mod testscript;
pub mod util;

pub use reifydb_testing_macro::{chaos_test, test};
