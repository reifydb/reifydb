// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

#[cfg(feature = "host")]
mod api;
#[cfg(feature = "host")]
mod boot;
#[cfg(feature = "host")]
mod builder;
#[cfg(feature = "host")]
mod context;
#[cfg(feature = "host")]
mod database;
#[cfg(feature = "sub_flow")]
mod durable_consume;
#[cfg(feature = "sub_flow")]
mod ephemeral_subscribe;
#[cfg(feature = "host")]
pub mod event;
#[cfg(feature = "host")]
mod health;
#[cfg(feature = "host")]
mod host;
#[cfg(feature = "host")]
pub mod progress;
#[cfg(feature = "host")]
mod session;
#[cfg(feature = "sub_flow")]
mod settle;
#[cfg(feature = "host")]
pub mod subsystem;
#[cfg(feature = "host")]
pub mod system;
#[cfg(feature = "host")]
pub mod test;
#[cfg(feature = "host")]
pub mod vendor;

#[cfg(feature = "host")]
pub use host::*;
pub use reifydb_codec as codec;
pub use reifydb_flow_window as window;
pub use reifydb_flow_window::state::{immutable, seal};
pub use reifydb_macro as r#macro;
pub use reifydb_model as model;
pub use reifydb_sdk as sdk;
pub use reifydb_value as value;
