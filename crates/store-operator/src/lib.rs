// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};

pub mod actor;
pub mod api;
mod buffer;
pub(crate) mod cache;
pub mod config;
pub mod error;
pub(crate) mod filter;
pub mod flush;
#[cfg(any(test, feature = "testing"))]
pub mod hooks;
pub mod operator_queue;
pub mod persistent;
pub mod store;
pub mod types;

pub struct OperatorStoreVersion;

impl HasVersion for OperatorStoreVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Single-version storage for flow operator state".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
