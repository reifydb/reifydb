// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::datetime::DateTime;

use crate::interface::catalog::object::ObjectId;

pub trait EventTimeReader: Send + Sync + 'static {
	fn watermark(&self, object: ObjectId) -> Option<DateTime>;
}
