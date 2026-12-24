// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};
use reifydb_model::operator_with::{
	ApplyWith,
	codec::{decode_apply_with, encode_apply_with},
};
use reifydb_value::config::ExtensionParams;

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout, read_count, write_count},
	hash::fnv,
};

const PARAM_BYTES_MIN: usize = 5;

impl PortLayout for ExtensionParams {
	const LAYOUT: u64 = fnv("ExtensionParams");
}

impl PortEncode for ExtensionParams {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.name().encode(writer)?;
		let mut params: Vec<_> = self.iter().collect();
		params.sort_unstable_by_key(|(key, _)| *key);
		write_count(params.len(), writer)?;
		for (key, value) in params {
			key.encode(writer)?;
			value.encode(writer)?;
		}
		Ok(())
	}
}

impl PortDecode<'_> for ExtensionParams {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let name = String::decode(reader)?;
		let count = read_count(reader, PARAM_BYTES_MIN)?;
		let mut params = HashMap::with_capacity(count);
		let mut previous = None;
		for _ in 0..count {
			let key = <&str>::decode(reader)?;
			if previous.is_some_and(|previous| previous >= key) {
				return Err(DecodeError::InvalidData(format!("param {key:?} is out of order")));
			}
			previous = Some(key);
			params.insert(key.to_string(), PortDecode::decode(reader)?);
		}
		Ok(ExtensionParams::new(name, params))
	}
}

impl PortLayout for ApplyWith {
	const LAYOUT: u64 = fnv("ApplyWith");
}

impl PortEncode for ApplyWith {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		encode_apply_with(self)?.encode(writer)
	}
}

impl PortDecode<'_> for ApplyWith {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		decode_apply_with(<&[u8]>::decode(reader)?)
			.map_err(|error| DecodeError::InvalidData(format!("apply with is not valid: {error}")))
	}
}
