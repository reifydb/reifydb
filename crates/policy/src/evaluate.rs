// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::Expression;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

pub trait PolicyEvaluator {
	fn evaluate_condition(&self, expr: &Expression, identity: IdentityId) -> Result<bool, ValueError>;
}
