// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod ast;
pub mod diagnostic;
pub mod print;
pub mod token;

pub const NAME: &str = "rql-syntax";

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub const DESCRIPTION: &str = "ReifyDB Query Language tokenizer and parser module";
