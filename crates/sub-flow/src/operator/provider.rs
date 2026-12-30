// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::error::FlowGraphError;
use reifydb_flow_async::operator::{BoxedHostOperator, provider::OperatorProvider};
use reifydb_model::{
	flow::parameter::DeclaredParameter, interface::catalog::flow::OperatorId, operator_with::ApplyWith,
};
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::operator::registry::CustomOperators;

pub struct StandardOperatorProvider {
	custom: CustomOperators,
}

impl StandardOperatorProvider {
	pub fn new(custom: CustomOperators) -> Self {
		Self {
			custom,
		}
	}
}

impl OperatorProvider for StandardOperatorProvider {
	fn parameters(&self, operator: &str) -> Option<&[DeclaredParameter]> {
		self.custom.get(operator).map(|entry| entry.descriptor.parameters.as_slice())
	}

	fn provide(
		&self,
		operator_id: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		let operator = params.name();

		if let Some(entry) = self.custom.get(operator) {
			return (entry.factory)(operator_id, params, with);
		}

		#[cfg(reifydb_target = "host")]
		{
			Err(ValueError::from(FlowGraphError::UnknownOperator {
				operator: operator.to_string(),
			}))
		}

		#[cfg(not(reifydb_target = "host"))]
		{
			Err(ValueError::from(FlowGraphError::ExternUnsupportedOnWasm))
		}
	}
}
