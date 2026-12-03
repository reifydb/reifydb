// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::interface::catalog::subscription::{HydrationConfig, SubscribeOptions};
use reifydb_sub_server::{
	format::WireFormat,
	wire::{WireParams, WireValue},
};
use reifydb_value::{
	params::Params,
	value::{queue::claim_count::ClaimCount, subscription::hydration_rows::HydrationRows},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct Request {
	pub id: String,
	#[serde(flatten)]
	pub payload: RequestPayload,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum RequestPayload {
	Auth(AuthRequest),
	Admin(AdminRequest),
	Command(CommandRequest),
	Query(QueryRequest),
	Subscribe(SubscribeRequest),
	Unsubscribe(UnsubscribeRequest),
	Call(CallRequest),
	QueueClaim(QueueClaimRequest),
	Logout,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueueClaimRequest {
	pub queue: String,

	pub worker: String,

	#[serde(rename = "max_n")]
	pub count_max: Option<ClaimCount>,

	pub lease_ttl: Option<String>,

	pub wait_for: Option<String>,

	#[serde(default)]
	pub format: WireFormat,

	pub unwrap: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AdminRequest {
	pub rql: String,

	pub params: Option<WireParams>,

	#[serde(default)]
	pub format: WireFormat,

	pub unwrap: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthRequest {
	pub token: Option<String>,
	pub method: Option<String>,
	pub credentials: Option<HashMap<String, String>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CommandRequest {
	pub rql: String,

	pub params: Option<WireParams>,

	#[serde(default)]
	pub format: WireFormat,

	pub unwrap: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryRequest {
	pub rql: String,

	pub params: Option<WireParams>,

	#[serde(default)]
	pub format: WireFormat,

	pub unwrap: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WireHydrationOptions {
	pub enabled: Option<bool>,

	#[serde(rename = "max_rows")]
	pub rows_max: Option<HydrationRows>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WireSubscribeOptions {
	pub hydration: Option<WireHydrationOptions>,

	pub throttle: Option<WireValue>,

	pub linger: Option<WireValue>,
}

impl WireSubscribeOptions {
	pub fn into_options(self) -> Result<SubscribeOptions, String> {
		Ok(SubscribeOptions {
			hydration: self.hydration.map_or_else(HydrationConfig::default, |hydration| HydrationConfig {
				enabled: hydration.enabled.unwrap_or(HydrationConfig::default().enabled),
				rows_max: hydration.rows_max,
			}),
			throttle: self.throttle.map(|throttle| throttle.into_duration("throttle")).transpose()?,
			linger: self.linger.map(|linger| linger.into_duration("linger")).transpose()?,
		})
	}
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SubscribeRequest {
	pub subscriptions: Vec<WireSubscribeItem>,

	#[serde(default)]
	pub format: WireFormat,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UnsubscribeRequest {
	pub subscription_ids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WireSubscribeItem {
	pub rql: String,

	pub params: Option<WireParams>,

	pub options: Option<WireSubscribeOptions>,
}

#[derive(Debug, PartialEq)]
pub enum SubscribeDecodeError {
	InvalidParams {
		index: usize,
		message: String,
	},
	InvalidOptions {
		index: usize,
		message: String,
	},
}

impl SubscribeRequest {
	pub fn into_queries(self) -> Result<Vec<(String, Params, SubscribeOptions)>, SubscribeDecodeError> {
		self.subscriptions
			.into_iter()
			.enumerate()
			.map(|(index, subscription)| {
				let params = match subscription.params {
					None => Params::None,
					Some(wire) => {
						wire.into_params().map_err(|e| SubscribeDecodeError::InvalidParams {
							index,
							message: format!("subscription {index}: {e}"),
						})?
					}
				};
				let options = match subscription.options {
					None => SubscribeOptions::default(),
					Some(wire) => wire.into_options().map_err(|e| {
						SubscribeDecodeError::InvalidOptions {
							index,
							message: format!("subscription {index}: {e}"),
						}
					})?,
				};
				Ok((subscription.rql, params, options))
			})
			.collect()
	}
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CallRequest {
	pub name: String,

	pub params: Option<WireParams>,

	#[serde(default)]
	pub format: Option<WireFormat>,
}

#[cfg(test)]
mod tests;
