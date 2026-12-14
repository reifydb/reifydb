// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

pub mod builders;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
pub mod chaos;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
pub mod in_process;
pub mod laid;
pub mod last_value;
pub mod output;
pub mod rolling_model;
pub mod state_store;
