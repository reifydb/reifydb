// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::value::decode_caller_value;
use reifydb_model::interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, HydrationConfig};
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows},
};

use crate::{
	error::SubServerGrpcError,
	generated::{self, TypedValue, params::Params as ProtoParamsOneof},
};

pub fn proto_params_to_params(proto: generated::Params) -> Result<Params, SubServerGrpcError> {
	match proto.params {
		None => Ok(Params::None),
		Some(ProtoParamsOneof::Ordinal(pos)) => {
			let values: Result<Vec<Value>, SubServerGrpcError> =
				pos.values.into_iter().map(typed_value_to_value).collect();
			Ok(Params::Ordinal(Arc::new(values?)))
		}
		Some(ProtoParamsOneof::Named(named)) => {
			let map: Result<HashMap<String, Value>, SubServerGrpcError> = named
				.values
				.into_iter()
				.map(|(k, tv)| typed_value_to_value(tv).map(|v| (k, v)))
				.collect();
			Ok(Params::Named(Arc::new(map?)))
		}
	}
}

fn typed_value_to_value(tv: TypedValue) -> Result<Value, SubServerGrpcError> {
	Ok(decode_caller_value(&tv.encoded)?)
}

pub fn proto_ephemeral_subscribe_options(
	proto: Option<generated::EphemeralSubscribeOptions>,
) -> Result<EphemeralSubscribeOptions, String> {
	let Some(proto) = proto else {
		return Ok(EphemeralSubscribeOptions::default());
	};
	Ok(EphemeralSubscribeOptions {
		hydration: proto.hydration.map_or_else(HydrationConfig::default, |hydration| HydrationConfig {
			enabled: hydration.enabled.unwrap_or(HydrationConfig::default().enabled),
			rows_max: hydration.max_rows.map(HydrationRows::new),
		}),
		throttle: proto.throttle.map(|throttle| typed_value_to_duration("throttle", throttle)).transpose()?,
		linger: proto.linger.map(|linger| typed_value_to_duration("linger", linger)).transpose()?,
	})
}

fn typed_value_to_duration(option: &str, tv: TypedValue) -> Result<Duration, String> {
	match decode_caller_value(&tv.encoded).map_err(|e| format!("option {option}: {e}"))? {
		Value::Duration(duration) => Ok(duration),
		other => Err(format!("option {option}: expected Duration, got {}", other.get_type())),
	}
}
