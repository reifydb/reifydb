// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

pub mod graph;
pub mod node;
pub mod run;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod txn;

#[cfg(test)]
mod tests;
