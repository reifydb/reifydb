// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(not(reifydb_single_threaded))]
pub mod acceptor;
#[cfg(not(reifydb_single_threaded))]
pub mod durable_subscription;
#[cfg(not(reifydb_single_threaded))]
pub mod ephemeral_subscription;
#[cfg(not(reifydb_single_threaded))]
pub mod factory;
#[cfg(not(reifydb_single_threaded))]
pub mod handler;
#[cfg(not(reifydb_single_threaded))]
pub mod protocol;
#[cfg(not(reifydb_single_threaded))]
pub mod response;
#[cfg(not(reifydb_single_threaded))]
pub mod subsystem;
