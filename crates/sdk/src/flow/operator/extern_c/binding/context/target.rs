// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::flow::OperatorId;

use crate::{
	error::SdkError,
	flow::operator::{context::StateTarget, extern_c::binding::context::ExternCContext},
};

impl ExternCContext {
	pub(crate) fn target(&self) -> OperatorId {
		self.target.unwrap_or_else(|| self.operator_id())
	}
}

impl StateTarget for ExternCContext {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError> {
		self.target = Some(operator);
		Ok(())
	}
}
