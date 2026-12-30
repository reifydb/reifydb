// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod accumulator;
pub mod coord;
pub mod driver;
pub mod drops;
pub mod engine;
pub mod factory;
pub mod kind;
pub mod meta;
pub mod mint;
pub mod prefetch;
pub mod settings;
pub mod span;
pub mod state;
pub mod state_access;
pub mod timer;
