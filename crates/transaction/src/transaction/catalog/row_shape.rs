// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::interface::catalog::change::CatalogTrackRowShapeChangeOperations;
use reifydb_value::error::ValueError;

use crate::transaction::admin::AdminTransaction;

impl CatalogTrackRowShapeChangeOperations for AdminTransaction {
	fn track_row_shape_created(&mut self, shape: RegisteredRowShape) -> Result<(), ValueError> {
		self.changes.row_shape.push(shape);
		Ok(())
	}
}
