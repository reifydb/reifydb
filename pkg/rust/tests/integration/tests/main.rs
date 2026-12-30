// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

mod auth;
mod authz_soundness;
mod catalog;
mod catalog_soundness;
mod decimal_rql;
mod dictionary_durability;
mod dictionary_optional;
mod digest_durability;
mod early_multi_flush;
mod export;
mod flow;
mod identity_kind;
mod metric;
mod partial_flush_crash;
mod persistence;
mod query_pins;
mod queue;
mod series_soundness;
mod slow_final_flush;
mod stop_hook;
mod storage;
mod system;
mod txviews_soundness;
mod virtual_table;
mod waloff_soundness;
mod wire_format;
