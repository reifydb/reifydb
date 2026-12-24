// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error, fmt};

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};
use reifydb_value::error::{Diagnostic, ValueError};

use crate::{
	error::SdkError,
	flow::port::{
		HostPort, HostPortClient,
		codec::{PortDecode, PortEncode},
	},
};

const STATUS_OK: u8 = 0;
const STATUS_ERROR: u8 = 1;

pub trait HostTransport {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError>;
}

pub trait GuestTransport {
	fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError>;
}

#[derive(Debug, PartialEq)]
pub enum PortError {
	Malformed(DecodeError),
	Unencodable(EncodeError),
	UnknownStatus(u8),
	ErrorOfAnotherMethod {
		asked: u8,
		answered: u8,
	},
	ReplyOfAnotherMethod {
		port: &'static str,
		method: &'static str,
		answered: Option<u8>,
	},
}

impl fmt::Display for PortError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			PortError::Malformed(error) => write!(f, "malformed port message: {error}"),
			PortError::Unencodable(error) => write!(f, "port message cannot be encoded: {error}"),
			PortError::UnknownStatus(status) => write!(f, "port reply has the unknown status {status}"),
			PortError::ErrorOfAnotherMethod {
				asked,
				answered,
			} => write!(f, "port method {asked} was asked and method {answered} answered with an error"),
			PortError::ReplyOfAnotherMethod {
				port,
				method,
				answered,
			} => write!(f, "{port}::{method} was asked and method {answered:?} answered"),
		}
	}
}

impl error::Error for PortError {}

impl From<DecodeError> for PortError {
	fn from(error: DecodeError) -> Self {
		PortError::Malformed(error)
	}
}

impl From<EncodeError> for PortError {
	fn from(error: EncodeError) -> Self {
		PortError::Unencodable(error)
	}
}

impl From<PortError> for SdkError {
	fn from(error: PortError) -> Self {
		SdkError::Serialization(error.to_string())
	}
}

pub fn decode_all<'wire, T>(message: &'wire [u8]) -> Result<T, DecodeError>
where
	T: PortDecode<'wire>,
{
	decode_rest(Reader::new(message))
}

fn decode_rest<'wire, T>(mut reader: Reader<'wire>) -> Result<T, DecodeError>
where
	T: PortDecode<'wire>,
{
	let value = T::decode(&mut reader)?;
	match reader.remaining() {
		0 => Ok(value),
		trailing => Err(DecodeError::TrailingBytes(trailing)),
	}
}

pub fn reply<R>(tag: u8, answer: Result<R, SdkError>) -> Result<Vec<u8>, PortError>
where
	R: PortEncode,
{
	let mut message = Vec::new();
	let mut writer = Writer::new(&mut message);
	match answer {
		Ok(value) => {
			writer.u8(STATUS_OK);
			value.encode(&mut writer)?;
		}
		Err(error) => {
			let ValueError(diagnostic) = error.into();
			writer.u8(STATUS_ERROR);
			writer.u8(tag);
			diagnostic.encode(&mut writer)?;
		}
	}
	Ok(message)
}

pub fn read_reply<R>(tag: u8, message: &[u8]) -> Result<R, SdkError>
where
	R: for<'wire> PortDecode<'wire>,
{
	let mut reader = Reader::new(message);
	match reader.u8().map_err(PortError::from)? {
		STATUS_OK => Ok(decode_rest(reader).map_err(PortError::from)?),
		STATUS_ERROR => {
			let answered = reader.u8().map_err(PortError::from)?;
			if answered != tag {
				return Err(PortError::ErrorOfAnotherMethod {
					asked: tag,
					answered,
				}
				.into());
			}
			let diagnostic: Diagnostic = decode_rest(reader).map_err(PortError::from)?;
			Err(SdkError::Engine(ValueError(Box::new(diagnostic))))
		}
		status => Err(PortError::UnknownStatus(status).into()),
	}
}

pub fn unexpected_reply(port: &'static str, method: &'static str, reply: &[u8]) -> SdkError {
	PortError::ReplyOfAnotherMethod {
		port,
		method,
		answered: reply.get(1).copied(),
	}
	.into()
}

pub struct NoHost;

impl HostTransport for NoHost {
	fn call(&mut self, _message: &[u8]) -> Result<Vec<u8>, SdkError> {
		Err(SdkError::Other("no host call outside apply and on_timer".to_string()))
	}
}

pub fn no_host() -> HostPortClient<NoHost> {
	HostPortClient {
		transport: NoHost,
	}
}
