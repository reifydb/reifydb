// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod backfill;
pub mod bulk_insert;
pub mod call;
pub mod engine;
pub mod ephemeral_subscription;
pub mod error;
pub mod flow_check;
pub mod flow_lineage;
pub mod lift;
pub mod query_floor;
pub mod queue;
#[cfg(not(reifydb_single_threaded))]
pub mod remote;
