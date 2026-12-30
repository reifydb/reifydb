// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod bootstrap_config;
#[cfg(feature = "sub_flow")]
mod caught_up;
#[cfg(feature = "sub_console")]
mod console;
mod embedded_hydrate;
#[cfg(all(feature = "sub_flow", not(reifydb_dst)))]
mod flow_default;
mod test_runner;
mod typed_builder;
mod wal_disabled;
#[cfg(all(feature = "sub_server_ws", not(reifydb_dst)))]
mod ws_keepalive;
#[cfg(all(feature = "sub_server_ws", feature = "sub_flow", not(reifydb_dst)))]
mod ws_stream_acceptor;
