// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
use std::sync::Arc;

#[cfg(reifydb_target = "host")]
use reifydb_codec::value::encode_params;
#[cfg(reifydb_target = "host")]
use reifydb_extension::operator::extern_c::loader::extern_c_operator_loader;
use reifydb_flow::error::FlowGraphError;
#[cfg(reifydb_target = "host")]
use reifydb_flow_async::error::FlowAsyncError;
use reifydb_flow_async::operator::{BoxedHostOperator, provider::OperatorProvider};
#[cfg(reifydb_target = "host")]
use reifydb_model::operator_with::codec::encode_apply_with;
use reifydb_model::{interface::catalog::flow::OperatorId, operator_with::ApplyWith};
#[cfg(reifydb_target = "host")]
use reifydb_value::params::Params;
use reifydb_value::{config::ExtensionParams, error::ValueError};
#[cfg(reifydb_target = "host")]
use tracing::instrument;

use crate::builder::CustomOperators;
#[cfg(reifydb_target = "host")]
use crate::{
	error::SubFlowError, operator::extern_c::ExternCOperatorHandle,
	operator::extern_rust::extern_rust_operator_loader,
};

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
	fn provide(
		&self,
		operator_id: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		let operator = params.name();

		if let Some(factory) = self.custom.get(operator) {
			return factory(operator_id, params, with);
		}

		#[cfg(reifydb_target = "host")]
		{
			if extern_rust_operator_loader().read().has_operator(operator) {
				return extern_rust_operator_loader().write().create_operator_by_name(
					operator,
					operator_id,
					params,
					with,
				);
			}

			if extern_c_operator_loader().read().has_operator(operator) {
				return self.create_extern_c_operator(operator, operator_id, params, with);
			}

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

#[cfg(reifydb_target = "host")]
impl StandardOperatorProvider {
	#[instrument(name = "flow::provider::create_extern_c_operator", level = "debug", skip(self, params, with), fields(operator = %operator, operator_id = ?operator_id))]
	fn create_extern_c_operator(
		&self,
		operator: &str,
		operator_id: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		let loader = extern_c_operator_loader();
		let mut loader_write = loader.write();

		let named = Params::Named(Arc::new(params.iter().map(|(k, v)| (k.clone(), v.clone())).collect()));
		let params_bytes = encode_params(&named).map_err(|e| {
			ValueError::from(FlowAsyncError::Encode {
				state: "operator params",
				cause: e.to_string(),
			})
		})?;

		let with_bytes = encode_apply_with(with)?;

		let created = loader_write.create_operator_by_name(operator, operator_id, &params_bytes, &with_bytes);
		let (descriptor, class, instance) = match created {
			Ok(created) => created,
			Err(e) => {
				return Err(ValueError::from(SubFlowError::CreateFailed {
					cause: format!("{:?}", e),
				}));
			}
		};

		Ok(Box::new(ExternCOperatorHandle::new(descriptor, class, instance, operator_id)))
	}
}
