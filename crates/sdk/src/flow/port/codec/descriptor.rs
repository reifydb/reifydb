// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};
use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	flow::parameter::{DeclaredParameter, ParameterKind},
	interface::flow::OperatorCapability,
};

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout, unknown_tag},
	hash::fnv,
};

const PARAMETER_KIND_LIST: u8 = 6;

impl PortLayout for OperatorClass {
	const LAYOUT: u64 = fnv("OperatorClass");
}

impl PortEncode for OperatorClass {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.u8(self.to_u8());
		Ok(())
	}
}

impl PortDecode<'_> for OperatorClass {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		let tag = reader.u8()?;
		OperatorClass::from_u8(tag).ok_or_else(|| unknown_tag("operator class", tag, offset))
	}
}

impl PortLayout for OperatorCapability {
	const LAYOUT: u64 = fnv("OperatorCapability");
}

impl PortEncode for OperatorCapability {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.bit().encode(writer)
	}
}

impl PortDecode<'_> for OperatorCapability {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let bit = reader.u32()?;
		OperatorCapability::ALL
			.iter()
			.copied()
			.find(|capability| capability.bit() == bit)
			.ok_or_else(|| DecodeError::InvalidData(format!("unknown operator capability bit {bit:#x}")))
	}
}

impl PortLayout for WindowRequirements {
	const LAYOUT: u64 = fnv("WindowRequirements");
}

impl PortEncode for WindowRequirements {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let Some(kinds) = self.kinds_bitmask() else {
			return Err(EncodeError::Serialization(format!("unknown window kind in {:?}", self.kinds)));
		};
		self.takes_window.encode(writer)?;
		kinds.encode(writer)?;
		writer.u8(self.domain.to_u8());
		self.needs.to_u32().encode(writer)
	}
}

impl PortDecode<'_> for WindowRequirements {
	const BYTES_MIN: usize = 10;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let takes_window = PortDecode::decode(reader)?;
		let kinds = reader.u32()?;
		let offset = reader.offset();
		let domain = reader.u8()?;
		let needs = reader.u32()?;
		Ok(WindowRequirements {
			takes_window,
			kinds: WindowRequirements::kinds_from_bitmask(kinds).ok_or_else(|| {
				DecodeError::InvalidData(format!("unknown window kind in the mask {kinds:#x}"))
			})?,
			domain: WindowSizeDomain::from_u8(domain)
				.ok_or_else(|| unknown_tag("window size domain", domain, offset))?,
			needs: WindowNeeds::from_u32(needs).ok_or_else(|| {
				DecodeError::InvalidData(format!("unknown window need in the mask {needs:#x}"))
			})?,
		})
	}
}

fn plain_kind_tag(kind: ParameterKind) -> Option<u8> {
	match kind {
		ParameterKind::Text => Some(0),
		ParameterKind::Bool => Some(1),
		ParameterKind::Integer => Some(2),
		ParameterKind::Number => Some(3),
		ParameterKind::Duration => Some(4),
		ParameterKind::Column => Some(5),
		ParameterKind::List(_) => None,
	}
}

fn plain_kind(tag: u8) -> Option<&'static ParameterKind> {
	match tag {
		0 => Some(&ParameterKind::Text),
		1 => Some(&ParameterKind::Bool),
		2 => Some(&ParameterKind::Integer),
		3 => Some(&ParameterKind::Number),
		4 => Some(&ParameterKind::Duration),
		5 => Some(&ParameterKind::Column),
		_ => None,
	}
}

impl PortLayout for ParameterKind {
	const LAYOUT: u64 = fnv("ParameterKind");
}

impl PortEncode for ParameterKind {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let plain = match self {
			ParameterKind::List(item) => {
				writer.u8(PARAMETER_KIND_LIST);
				**item
			}
			kind => *kind,
		};
		match plain_kind_tag(plain) {
			Some(tag) => {
				writer.u8(tag);
				Ok(())
			}
			None => Err(EncodeError::Serialization("a parameter cannot be a list of lists".to_string())),
		}
	}
}

impl PortDecode<'_> for ParameterKind {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let mut offset = reader.offset();
		let mut tag = reader.u8()?;
		let list = tag == PARAMETER_KIND_LIST;
		if list {
			offset = reader.offset();
			tag = reader.u8()?;
		}
		let kind = plain_kind(tag).ok_or_else(|| unknown_tag("parameter kind", tag, offset))?;
		Ok(match list {
			true => ParameterKind::List(kind),
			false => *kind,
		})
	}
}

impl PortLayout for DeclaredParameter {
	const LAYOUT: u64 = fnv("DeclaredParameter");
}

impl PortEncode for DeclaredParameter {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.name.encode(writer)?;
		self.kind.encode(writer)?;
		self.required.encode(writer)?;
		self.description.encode(writer)
	}
}

impl PortDecode<'_> for DeclaredParameter {
	const BYTES_MIN: usize = 10;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(DeclaredParameter {
			name: PortDecode::decode(reader)?,
			kind: PortDecode::decode(reader)?,
			required: PortDecode::decode(reader)?,
			description: PortDecode::decode(reader)?,
		})
	}
}
