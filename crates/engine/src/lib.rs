// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};

pub mod backfill;
pub mod bulk_insert;
pub mod call;
pub mod engine;
pub mod environment;
pub mod ephemeral_subscription;
pub mod error;
pub mod flow_check;
pub mod flow_sync;
pub mod lift;
pub mod partition;
pub mod policy;
pub mod query_floor;
pub mod queue;
#[cfg(not(reifydb_single_threaded))]
pub mod remote;
pub mod row_sequence;
pub mod run_tests;
pub mod session;
pub mod transaction;
pub mod vm;

pub struct EngineVersion;

impl HasVersion for EngineVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Query execution and processing engine module".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
