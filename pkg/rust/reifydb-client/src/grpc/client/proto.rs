// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::{Frame, decode::decode_frames},
	value::encode_value,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::sources::WithSources,
	params::Params,
	value::{Value, ephemeral_subscription::hydration_rows::HydrationRows},
};
use serde_json::from_str as serde_json_from_str;
use tonic::{Code, Status};

use crate::{
	ephemeral_subscription::EphemeralSubscriptionConfig,
	error::ClientError,
	grpc::generated::{
		EphemeralSubscribeOptions as ProtoEphemeralSubscribeOptions, HydrationOptions as ProtoHydrationOptions,
		NamedParams, OrdinalParams, Params as ProtoParams, TypedValue, params::Params as ProtoParamsOneof,
	},
};

pub(crate) fn decode_rbcf(bytes: &[u8]) -> Result<Vec<Frame>, ValueError> {
	decode_frames(bytes).map_err(|e| ClientError::Decode(format!("failed to decode RBCF payload: {}", e)).into())
}

pub(crate) fn decode_close_reason(reason: &str) -> Diagnostic {
	serde_json_from_str::<WithSources<Diagnostic>>(reason).map(|carried| carried.value).unwrap_or_else(|e| {
		let undecodable: ValueError =
			ClientError::Decode(format!("failed to decode the close reason: {}", e)).into();
		*undecodable.0
	})
}

pub(crate) fn params_to_proto(params: Params) -> Result<Option<ProtoParams>, ValueError> {
	Ok(match params {
		Params::None => None,
		Params::Ordinal(values) => Some(ProtoParams {
			params: Some(ProtoParamsOneof::Ordinal(OrdinalParams {
				values: Arc::unwrap_or_clone(values)
					.into_iter()
					.map(value_to_typed_value)
					.collect::<Result<_, ValueError>>()?,
			})),
		}),
		Params::Named(map) => Some(ProtoParams {
			params: Some(ProtoParamsOneof::Named(NamedParams {
				values: Arc::unwrap_or_clone(map)
					.into_iter()
					.map(|(k, v)| Ok((k, value_to_typed_value(v)?)))
					.collect::<Result<_, ValueError>>()?,
			})),
		}),
	})
}

pub(crate) fn ephemeral_subscription_options_to_proto(
	config: &EphemeralSubscriptionConfig,
) -> Result<ProtoEphemeralSubscribeOptions, ValueError> {
	Ok(ProtoEphemeralSubscribeOptions {
		hydration: Some(ProtoHydrationOptions {
			enabled: Some(config.hydration.enabled),
			max_rows: config.hydration.rows_max.map(HydrationRows::rows),
		}),
		throttle: config
			.throttle
			.map(|throttle| value_to_typed_value(Value::Duration(throttle.duration())))
			.transpose()?,
		linger: config
			.linger
			.map(|linger| value_to_typed_value(Value::Duration(linger.duration())))
			.transpose()?,
	})
}

fn value_to_typed_value(value: Value) -> Result<TypedValue, ValueError> {
	Ok(TypedValue {
		encoded: encode_value(&value)
			.map_err(|e| ClientError::Encode(format!("failed to encode value: {}", e)))?,
	})
}

pub(crate) fn status_to_error(status: Status) -> ValueError {
	match serde_json_from_str::<WithSources<Diagnostic>>(status.message()) {
		Ok(carried) => ValueError(Box::new(carried.value)),
		Err(e) if status.message().trim_start().starts_with('{') => {
			ClientError::Decode(format!("failed to decode gRPC diagnostic: {}", e)).into()
		}
		Err(_) if matches!(status.code(), Code::Unavailable | Code::Cancelled | Code::Unknown) => {
			ClientError::ConnectionLost.into()
		}
		Err(_) => ClientError::Transport(format!("gRPC {:?}: {}", status.code(), status.message())).into(),
	}
}
