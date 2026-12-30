// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::interceptor::transaction::{PrePublishContext, PrePublishInterceptor};
use reifydb_value::error::ValueError;

use crate::catalog::Catalog;

pub struct CatalogCacheInterceptor {
	catalog: Catalog,
}

impl CatalogCacheInterceptor {
	pub fn new(catalog: &Catalog) -> Self {
		Self {
			catalog: catalog.clone(),
		}
	}
}

impl PrePublishInterceptor for CatalogCacheInterceptor {
	fn intercept(&self, ctx: &mut PrePublishContext<'_>) -> Result<(), ValueError> {
		self.catalog.cache_published_changes(ctx)
	}
}
