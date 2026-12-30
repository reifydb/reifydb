// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	typeinfo::{decode_value_type, encode_value_type},
	writer::Writer,
};
use reifydb_value::{
	error::{Diagnostic, DiagnosticColumn, operator_chain::OperatorChainEntry},
	fragment::{Fragment, StatementColumn, StatementLine},
};

use crate::flow::port::codec::{PortDecode, PortEncode, unknown_tag};

const FRAGMENT_NONE: u8 = 0;
const FRAGMENT_STATEMENT: u8 = 1;
const FRAGMENT_INTERNAL: u8 = 2;
const CAUSE_NONE: u8 = 0;
const CAUSE_SOME: u8 = 1;
const COLUMN_LIMIT: u32 = 1 << 24;

impl PortEncode for Diagnostic {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let Diagnostic {
			code,
			rql,
			message,
			column,
			fragment,
			label,
			help,
			notes,
			cause,
			operator_chain,
		} = self;
		code.encode(writer)?;
		rql.encode(writer)?;
		message.encode(writer)?;
		column.encode(writer)?;
		fragment.encode(writer)?;
		label.encode(writer)?;
		help.encode(writer)?;
		notes.encode(writer)?;
		operator_chain.encode(writer)?;
		match cause {
			None => {
				writer.u8(CAUSE_NONE);
				Ok(())
			}
			Some(cause) => {
				writer.u8(CAUSE_SOME);
				writer.nested(|writer| cause.encode(writer))
			}
		}
	}
}

impl PortDecode<'_> for Diagnostic {
	const BYTES_MIN: usize = 19;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(Diagnostic {
			code: PortDecode::decode(reader)?,
			rql: PortDecode::decode(reader)?,
			message: PortDecode::decode(reader)?,
			column: PortDecode::decode(reader)?,
			fragment: PortDecode::decode(reader)?,
			label: PortDecode::decode(reader)?,
			help: PortDecode::decode(reader)?,
			notes: PortDecode::decode(reader)?,
			operator_chain: PortDecode::decode(reader)?,
			cause: decode_cause(reader)?,
		})
	}
}

fn decode_cause(reader: &mut Reader<'_>) -> Result<Option<Box<Diagnostic>>, DecodeError> {
	let offset = reader.offset();
	match reader.u8()? {
		CAUSE_NONE => Ok(None),
		CAUSE_SOME => reader.nested(Diagnostic::decode).map(|cause| Some(Box::new(cause))),
		tag => Err(unknown_tag("diagnostic cause", tag, offset)),
	}
}

impl PortEncode for DiagnosticColumn {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.name.encode(writer)?;
		encode_value_type(writer, &self.r#type)
	}
}

impl PortDecode<'_> for DiagnosticColumn {
	const BYTES_MIN: usize = 5;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(DiagnosticColumn {
			name: PortDecode::decode(reader)?,
			r#type: decode_value_type(reader)?,
		})
	}
}

impl PortEncode for OperatorChainEntry {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.node_id.encode(writer)?;
		self.operator_name.encode(writer)?;
		self.operator_version.encode(writer)
	}
}

impl PortDecode<'_> for OperatorChainEntry {
	const BYTES_MIN: usize = 16;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(OperatorChainEntry {
			node_id: PortDecode::decode(reader)?,
			operator_name: PortDecode::decode(reader)?,
			operator_version: PortDecode::decode(reader)?,
		})
	}
}

impl PortEncode for Fragment {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		match self {
			Fragment::None => {
				writer.u8(FRAGMENT_NONE);
				Ok(())
			}
			Fragment::Statement {
				source,
				range,
				line,
				column,
			} => {
				writer.u8(FRAGMENT_STATEMENT);
				source.as_ref().encode(writer)?;
				range.start.encode(writer)?;
				range.end.encode(writer)?;
				line.0.encode(writer)?;
				column.0.encode(writer)
			}
			Fragment::Internal {
				text,
			} => {
				writer.u8(FRAGMENT_INTERNAL);
				text.as_ref().encode(writer)
			}
			Fragment::Derived {
				..
			} => self.clone().into_statement().encode(writer),
		}
	}
}

impl PortDecode<'_> for Fragment {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			FRAGMENT_NONE => Ok(Fragment::None),
			FRAGMENT_STATEMENT => decode_statement(reader),
			FRAGMENT_INTERNAL => Ok(Fragment::Internal {
				text: Arc::from(<&str>::decode(reader)?),
			}),
			tag => Err(unknown_tag("fragment", tag, offset)),
		}
	}
}

fn decode_statement(reader: &mut Reader<'_>) -> Result<Fragment, DecodeError> {
	let source = <&str>::decode(reader)?;
	let range = reader.u32()?..reader.u32()?;
	let line = reader.u32()?;
	let column = reader.u32()?;
	let start = usize::try_from(range.start).ok();
	let end = usize::try_from(range.end).ok();
	let text = start.zip(end).and_then(|(start, end)| source.get(start..end));
	if text.is_none() {
		return Err(DecodeError::InvalidData(format!(
			"fragment {range:?} is not a piece of its {} byte statement",
			source.len()
		)));
	}
	if line == 0 {
		return Err(DecodeError::InvalidData("fragment line 0, lines start at 1".to_string()));
	}
	if column > COLUMN_LIMIT {
		return Err(DecodeError::InvalidData(format!("fragment column {column} is past {COLUMN_LIMIT}")));
	}
	Ok(Fragment::Statement {
		source: Arc::from(source),
		range,
		line: StatementLine(line),
		column: StatementColumn(column),
	})
}
