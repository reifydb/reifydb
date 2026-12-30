// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod actor;
pub mod engine;
pub mod expire;
pub mod factory;
pub mod gc;
pub mod plane;
pub mod queue;
pub mod store;
pub mod subsystem;
