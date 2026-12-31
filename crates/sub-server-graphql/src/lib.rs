// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

#[cfg(not(reifydb_single_threaded))]
pub mod actor;
#[cfg(not(reifydb_single_threaded))]
mod address;
#[cfg(not(reifydb_single_threaded))]
pub mod factory;
#[cfg(not(reifydb_single_threaded))]
pub mod graphiql;
#[cfg(not(reifydb_single_threaded))]
pub mod handler;
pub mod introspection;
#[cfg(not(reifydb_single_threaded))]
pub mod media;
pub mod read;
pub mod request;
pub mod response;
#[cfg(not(reifydb_single_threaded))]
pub mod routes;
pub mod schema;
#[cfg(not(reifydb_single_threaded))]
pub mod state;
#[cfg(not(reifydb_single_threaded))]
pub mod subsystem;
#[cfg(not(reifydb_single_threaded))]
pub mod ws;
