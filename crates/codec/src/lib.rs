// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod constraint;
pub mod error;
#[cfg(feature = "json")]
pub mod json;
pub mod key;
pub mod log;
pub mod nesting_depth;
pub mod primitive;
pub mod reader;
pub mod result_set;
pub mod row;
pub mod tag;
pub mod typeinfo;
mod unscaled;
pub mod value;
pub mod wire;
pub mod writer;
