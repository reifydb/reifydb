// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use crate::{cache::CatalogCache, store::row_shape::find::load_all_row_shapes};

#[instrument(
	name = "cache::load_row_shapes",
	level = "debug",
	skip(rx, catalog),
	fields(shape_count = field::Empty)
)]
pub(crate) fn load_row_shapes(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let shapes = load_all_row_shapes(rx)?;

	Span::current().record("shape_count", shapes.len());

	for shape in shapes {
		catalog.set_row_shape(shape);
	}

	Ok(())
}
