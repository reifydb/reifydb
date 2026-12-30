// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use std::{any::Any, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};

use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub mod bootstrap;
pub mod cache;
pub mod catalog;
pub mod row_sequence;
pub mod store;
pub mod system;
pub mod test_utils;
pub mod vtable;

pub struct CatalogStore;

pub fn new_catalog(cache: CatalogCache) -> Catalog {
	Catalog::new(Arc::new(CatalogImpl::new(cache)))
}

pub fn testing_catalog() -> Catalog {
	new_catalog(CatalogCache::new())
}

pub fn cache_of(catalog: &Catalog) -> &CatalogCache {
	let catalog: &dyn Any = &**catalog;
	&catalog.downcast_ref::<CatalogImpl>().expect("the catalog handle wraps the catalog of this crate").cache
}

pub struct CatalogVersion;

impl HasVersion for CatalogVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Database catalog and metadata management module".to_string(),
			r#type: ComponentType::Module,
		}
	}
}
