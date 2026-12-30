// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod actors;
pub mod commit;
pub mod common;
pub mod default;
pub mod delta;
pub mod epoch;
pub mod error;
pub mod execution;
pub mod fingerprint;
pub mod flow;
pub mod interface;
pub mod key;
pub mod lifecycle;
pub mod metrics;
pub mod operator_with;
pub mod partition;
pub mod profiler;
pub mod retry;
pub mod ring;
pub mod row;
pub mod sort;
pub mod state;
pub mod testing;
pub mod util;
pub mod value;
