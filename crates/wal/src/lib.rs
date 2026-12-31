// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod body;
pub mod cursors;
pub mod device;
pub mod error;
pub mod log;
pub mod log_floor;
pub mod nop;
pub mod record;
pub mod recovered;
pub mod replay;
pub mod roll;
pub mod sync;
#[cfg(feature = "testing")]
pub mod testing;
pub mod wal;
pub mod write;
