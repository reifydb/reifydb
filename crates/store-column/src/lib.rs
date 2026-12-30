// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};

pub mod block;
pub mod bucket;
pub mod compress;
pub mod decode;
pub mod device;
pub mod encode;
pub mod error;
pub mod native;
pub mod persist;
pub mod reader;
pub mod session;
pub mod stats;
pub mod store;
#[cfg(feature = "testing")]
pub mod testing;

pub struct ColumnStoreVersion;

impl HasVersion for ColumnStoreVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Columnar block storage for sealed series".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
