// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(feature = "host")]
extern crate self as reifydb_sdk;

pub mod common;
#[cfg(feature = "host")]
pub mod error;
#[cfg(feature = "host")]
pub mod flow;
#[cfg(feature = "host")]
pub mod procedure;

#[cfg(feature = "host")]
#[doc(hidden)]
pub use reifydb_codec as __codec;
