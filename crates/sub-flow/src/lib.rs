// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod builder;
pub(crate) mod check;
pub(crate) mod commit;
pub(crate) mod control;
pub(crate) mod discovery;
pub mod error;
pub mod marker;
pub mod operator;
pub mod progress;
pub mod subsystem;
