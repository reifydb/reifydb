// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

#[cfg(not(reifydb_single_threaded))]
pub mod auth;
pub(crate) mod common;
#[cfg(not(reifydb_single_threaded))]
pub mod grpc;
mod http_transport_failures;
mod hydrate;
mod malformed_server_replies;
#[cfg(not(reifydb_single_threaded))]
pub mod meta;
mod nested_option_statements;
#[cfg(not(reifydb_single_threaded))]
pub mod params;
#[cfg(not(reifydb_single_threaded))]
#[path = "common/proxy.rs"]
pub(crate) mod proxy;
#[cfg(not(reifydb_single_threaded))]
pub mod queue;
mod scripts_grpc;
mod scripts_http;
mod scripts_ws;
mod wire_format_conformance;
mod wire_format_validation;
#[cfg(not(reifydb_single_threaded))]
pub mod ws;
mod ws_unexpected_replies;
