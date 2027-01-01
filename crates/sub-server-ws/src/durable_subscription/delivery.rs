// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	json::to::convert_result_sets,
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions},
	row::{layout::RowLayout, view::Row},
};
use reifydb_sub_core::envelope::{BinaryKind, encode_rbcf_envelope};
use reifydb_sub_server::{
	format::WireFormat,
	response::{CONTENT_TYPE_JSON, CONTENT_TYPE_RESULT_SETS, resolve_response_json},
};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_value::error::Diagnostic;
use serde_json::{Value as JsonValue, from_str, json};
use tokio::sync::mpsc;

use crate::{ephemeral_subscription::registry::PushMessage, response::DurableSubscriptionRecordsPayload};

pub struct WsDurableDelivery {
	push_tx: mpsc::UnboundedSender<PushMessage>,
	format: WireFormat,
}

impl WsDurableDelivery {
	pub fn new(push_tx: mpsc::UnboundedSender<PushMessage>, format: WireFormat) -> Self {
		Self {
			push_tx,
			format,
		}
	}
}

impl DurableSubscriptionDelivery for WsDurableDelivery {
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery {
		let message = match encode_records(self.format, consumer, &layout, rows) {
			Ok(message) => message,
			Err(message) => {
				return DurableDelivery::EncodeFailed {
					message,
				};
			}
		};
		if self.push_tx.send(message).is_ok() {
			DurableDelivery::Delivered
		} else {
			DurableDelivery::Disconnected
		}
	}

	fn deliver_closed(&self, consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery {
		if self.push_tx
			.send(PushMessage::DurableSubscriptionClosed {
				consumer_id: consumer.format(),
				reason,
			})
			.is_ok()
		{
			DurableDelivery::Delivered
		} else {
			DurableDelivery::Disconnected
		}
	}

	fn is_busy(&self) -> bool {
		false
	}
}

pub fn encode_records(
	format: WireFormat,
	consumer: DurableConsumerId,
	layout: &RowLayout,
	rows: Vec<Row>,
) -> Result<PushMessage, String> {
	let result_sets = vec![ResultSet::new(layout, rows).map_err(|e| e.to_string())?];
	Ok(match format {
		WireFormat::Rbcf => {
			let rbcf =
				encode_result_sets(&result_sets, &EncodeOptions::fast()).map_err(|e| e.to_string())?;
			PushMessage::DurableRecordsRbcf {
				envelope: encode_rbcf_envelope(BinaryKind::Records, &consumer.format(), &rbcf, None),
			}
		}
		WireFormat::Json => {
			let resolved = resolve_response_json(result_sets, false)?;
			PushMessage::DurableRecordsJson {
				payload: DurableSubscriptionRecordsPayload {
					consumer_id: consumer.format(),
					content_type: CONTENT_TYPE_JSON.to_string(),
					body: from_str(&resolved.body).unwrap_or(JsonValue::String(resolved.body)),
				},
			}
		}
		WireFormat::Results => PushMessage::DurableRecordsJson {
			payload: DurableSubscriptionRecordsPayload {
				consumer_id: consumer.format(),
				content_type: CONTENT_TYPE_RESULT_SETS.to_string(),
				body: json!({ "results": convert_result_sets(&result_sets).map_err(|e| e.to_string())? }),
			},
		},
	})
}
