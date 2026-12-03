// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

pub mod config;
pub mod export_batch_size;
#[cfg(not(reifydb_single_threaded))]
pub mod factory;
pub mod queue_size;
#[cfg(not(reifydb_single_threaded))]
pub mod subsystem;
