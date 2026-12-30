// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod accept;
pub mod actor;
pub mod auth;
pub mod binding;
pub mod claim;
pub mod dispatch;
pub mod ephemeral_subscription;
pub mod execute;
pub mod format;
pub mod interceptor;
#[cfg(not(reifydb_single_threaded))]
pub mod login;
pub mod response;
pub mod rql_length;
#[cfg(not(reifydb_single_threaded))]
pub mod serve;
pub mod state;
pub mod wire;
