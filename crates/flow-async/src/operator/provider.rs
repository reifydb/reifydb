// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::error::FlowGraphError;
use reifydb_model::{
	flow::parameter::DeclaredParameter, interface::catalog::flow::OperatorId, operator_with::ApplyWith,
};
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::operator::BoxedHostOperator;

pub trait OperatorProvider: Send + Sync {
	fn parameters(&self, operator: &str) -> Option<&[DeclaredParameter]>;

	fn provide(
		&self,
		operator_id: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError>;
}

pub struct EmptyOperatorProvider;

impl OperatorProvider for EmptyOperatorProvider {
	fn parameters(&self, _operator: &str) -> Option<&[DeclaredParameter]> {
		None
	}

	fn provide(
		&self,
		_operator_id: OperatorId,
		params: &ExtensionParams,
		_with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		Err(ValueError::from(FlowGraphError::UnknownOperator {
			operator: params.name().to_string(),
		}))
	}
}
