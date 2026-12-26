// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{frame::decode::decode_frames, json::from::frames_from_envelope};
use reifydb_value::{error::ValueError, fragment::sources::WithSources};
use serde::Deserialize;
use serde_json::{Value, from_str};

use crate::{
	ChangePayload, ErrResponse, FrameChange, Response, ResponseMeta, ResponsePayload, WireChangePayload,
	WireDurableSubscriptionRecordsPayload, WireEphemeralSubscribeItem, changes::frames_to_changes,
	durable_subscription::DurableRecords, ephemeral_subscription::EphemeralSubscribeItem,
	ephemeral_subscription_options_to_wire, error::ClientError, ws::client::ClientResponse,
};

const CONTENT_TYPE_RBCF: &str = "application/vnd.reifydb.rbcf";

pub(crate) fn ephemeral_subscriptions_to_wire(items: &[EphemeralSubscribeItem<'_>]) -> Vec<WireEphemeralSubscribeItem> {
	items.iter()
		.map(|item| WireEphemeralSubscribeItem {
			rql: item.rql.to_string(),
			options: ephemeral_subscription_options_to_wire(&item.config),
		})
		.collect()
}

pub(crate) fn request_id_of(text: &str) -> Option<String> {
	#[derive(Deserialize)]
	struct Identified {
		id: String,
	}
	from_str::<Identified>(text).ok().map(|identified| identified.id)
}

pub(crate) fn parse_rbcf_change_envelope(data: &[u8]) -> Option<Vec<ChangePayload>> {
	if data.len() < 5 || data[0] != 0x01 {
		return None;
	}
	let num_entries = u32::from_le_bytes(data[1..5].try_into().ok()?) as usize;
	let mut pos = 5;
	let mut entries = Vec::with_capacity(num_entries);
	for _ in 0..num_entries {
		if data.len() < pos + 4 {
			return None;
		}
		let sub_id_len = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
		pos += 4;
		if data.len() < pos + sub_id_len + 4 {
			return None;
		}
		let sub_id = String::from_utf8_lossy(&data[pos..pos + sub_id_len]).into_owned();
		pos += sub_id_len;
		let rbcf_len = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
		pos += 4;
		if data.len() < pos + rbcf_len {
			entries.push(ChangePayload {
				ephemeral_subscription_id: sub_id,
				content_type: "application/vnd.reifydb.rbcf".to_string(),
				body: Value::Null,
				changes: Vec::new(),
				decode_error: Some(format!(
					"change entry truncated: declared {} payload bytes, {} remain",
					rbcf_len,
					data.len() - pos
				)),
			});
			break;
		}
		let (changes, decode_error) = changes_from_rbcf(&data[pos..pos + rbcf_len]);
		pos += rbcf_len;
		entries.push(ChangePayload {
			ephemeral_subscription_id: sub_id,
			content_type: "application/vnd.reifydb.rbcf".to_string(),
			body: Value::Null,
			changes,
			decode_error,
		});
	}
	Some(entries)
}

pub(crate) fn query_response_from_rbcf(id: String, rbcf: &[u8], meta: Option<ResponseMeta>) -> ClientResponse {
	match decode_frames(rbcf) {
		Ok(frames) => ClientResponse::Frames(frames, meta),
		Err(e) => {
			let error: ValueError =
				ClientError::Decode(format!("failed to decode RBCF payload: {}", e)).into();
			ClientResponse::Json(Box::new(Response {
				id,
				payload: ResponsePayload::Err(ErrResponse {
					diagnostic: WithSources {
						value: *error.0,
					},
				}),
			}))
		}
	}
}

pub(crate) fn changes_from_rbcf(rbcf: &[u8]) -> (Vec<FrameChange>, Option<String>) {
	match decode_frames(rbcf) {
		Ok(frames) => (frames_to_changes(frames), None),
		Err(e) => (Vec::new(), Some(e.to_string())),
	}
}

fn changes_from_envelope(body: Value) -> (Vec<FrameChange>, Option<String>) {
	match frames_from_envelope(body) {
		Ok(frames) => (frames_to_changes(frames), None),
		Err(e) => (Vec::new(), Some(e.to_string())),
	}
}

pub(crate) fn change_entries_from_json(wire: WireChangePayload) -> Vec<ChangePayload> {
	wire.entries
		.into_iter()
		.map(|entry| {
			let (changes, decode_error) = changes_from_envelope(entry.body.clone());
			ChangePayload {
				ephemeral_subscription_id: entry.ephemeral_subscription_id,
				content_type: entry.content_type,
				body: entry.body,
				changes,
				decode_error,
			}
		})
		.collect()
}

pub(crate) fn durable_records_from_json(wire: WireDurableSubscriptionRecordsPayload) -> DurableRecords {
	let decoded = frames_from_envelope(wire.body.clone()).map_err(|e| e.to_string());
	DurableRecords::decoded(wire.consumer_id, wire.content_type, wire.body, decoded)
}

pub(crate) fn durable_records_from_rbcf(consumer_id: String, rbcf: &[u8]) -> DurableRecords {
	let decoded = decode_frames(rbcf).map_err(|e| e.to_string());
	DurableRecords::decoded(consumer_id, CONTENT_TYPE_RBCF.to_string(), Value::Null, decoded)
}
