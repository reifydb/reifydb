// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error, fmt};

use reifydb_value::error::{Diagnostic, ValueError};

#[derive(Debug)]
pub enum ClientError {
	ConnectionLost,

	Timeout,

	NotAuthenticated(String),

	UnsupportedWireFormat(String),

	UnexpectedResponse(String),

	Decode(String),

	Encode(String),

	Transport(String),

	Server(Box<Diagnostic>),
}

impl fmt::Display for ClientError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			ClientError::ConnectionLost => write!(f, "Connection lost"),
			ClientError::Timeout => write!(f, "Operation timed out"),
			ClientError::NotAuthenticated(msg) => write!(f, "Authentication failed: {}", msg),
			ClientError::UnsupportedWireFormat(msg) => write!(f, "{}", msg),
			ClientError::UnexpectedResponse(msg) => write!(f, "{}", msg),
			ClientError::Decode(msg) => write!(f, "{}", msg),
			ClientError::Encode(msg) => write!(f, "{}", msg),
			ClientError::Transport(msg) => write!(f, "{}", msg),
			ClientError::Server(diagnostic) => write!(f, "{}", diagnostic.message),
		}
	}
}

impl error::Error for ClientError {}

impl From<ClientError> for ValueError {
	fn from(err: ClientError) -> Self {
		let diagnostic = match err {
			ClientError::Server(diagnostic) => return ValueError(diagnostic),
			ClientError::ConnectionLost => diag("CONNECTION_LOST", "Connection lost".to_string()),
			ClientError::Timeout => diag("TIMEOUT", "Operation timed out".to_string()),
			ClientError::NotAuthenticated(msg) => diag("AUTH_FAILED", msg),
			ClientError::UnsupportedWireFormat(msg) => diag("INVALID_FORMAT", msg),
			ClientError::UnexpectedResponse(msg) => diag("UNEXPECTED_RESPONSE", msg),
			ClientError::Decode(msg) => diag("DECODE", msg),
			ClientError::Encode(msg) => diag("ENCODE", msg),
			ClientError::Transport(msg) => diag("TRANSPORT", msg),
		};
		ValueError(Box::new(diagnostic))
	}
}

impl From<ValueError> for ClientError {
	fn from(err: ValueError) -> Self {
		ClientError::Server(err.0)
	}
}

fn diag(code: &str, message: String) -> Diagnostic {
	Diagnostic {
		code: code.to_string(),
		message,
		..Default::default()
	}
}

#[cfg(test)]
mod tests;
