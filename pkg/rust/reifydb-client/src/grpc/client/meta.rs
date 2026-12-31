// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};

use crate::{ResponseMeta, error::ClientError};

pub(crate) fn extract_meta(metadata: &MetadataMap) -> Result<Option<ResponseMeta>, ValueError> {
	let fingerprint = metadata.get("x-fingerprint").and_then(|v| v.to_str().ok());
	let duration = metadata.get("x-duration").and_then(|v| v.to_str().ok());
	let (Some(fingerprint), Some(duration)) = (fingerprint, duration) else {
		return Ok(None);
	};
	Ok(Some(ResponseMeta {
		fingerprint: fingerprint.to_string(),
		duration: duration.to_string(),
		commit_version: metadata
			.get("x-commit-version")
			.map(|value| read_version("x-commit-version", Some(value)))
			.transpose()?,
		written_version: read_version("x-written-version", metadata.get("x-written-version"))?,
		durable_version: read_version("x-durable-version", metadata.get("x-durable-version"))?,
	}))
}

fn read_version(name: &str, value: Option<&MetadataValue<Ascii>>) -> Result<u64, ClientError> {
	let value =
		value.ok_or_else(|| ClientError::Decode(format!("the reply could not be read: {name} is missing")))?;
	value.to_str().ok().and_then(|text| text.parse().ok()).ok_or_else(|| {
		ClientError::Decode(format!("the reply could not be read: {name} is not a version, got {value:?}"))
	})
}
