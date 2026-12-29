// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::interface::catalog::id::{connector::BindingId, object::NamespaceId, routine::ProcedureId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum HttpMethod {
	Get,
	Post,
	Put,
	Patch,
	Delete,
}

impl HttpMethod {
	pub fn as_str(&self) -> &'static str {
		match self {
			HttpMethod::Get => "GET",
			HttpMethod::Post => "POST",
			HttpMethod::Put => "PUT",
			HttpMethod::Patch => "PATCH",
			HttpMethod::Delete => "DELETE",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"GET" => Some(HttpMethod::Get),
			"POST" => Some(HttpMethod::Post),
			"PUT" => Some(HttpMethod::Put),
			"PATCH" => Some(HttpMethod::Patch),
			"DELETE" => Some(HttpMethod::Delete),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BindingFormat {
	Json,
	Results,
	Rbcf,
}

impl BindingFormat {
	pub fn as_str(&self) -> &'static str {
		match self {
			BindingFormat::Json => "json",
			BindingFormat::Results => "results",
			BindingFormat::Rbcf => "rbcf",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"json" => Some(BindingFormat::Json),
			"results" => Some(BindingFormat::Results),
			"rbcf" => Some(BindingFormat::Rbcf),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BindingProtocol {
	Http {
		method: HttpMethod,
		path: String,
	},
	Grpc {
		name: String,
	},
	Ws {
		name: String,
	},
}

impl BindingProtocol {
	pub fn protocol_str(&self) -> &'static str {
		match self {
			BindingProtocol::Http {
				..
			} => "http",
			BindingProtocol::Grpc {
				..
			} => "grpc",
			BindingProtocol::Ws {
				..
			} => "ws",
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Binding {
	pub id: BindingId,
	pub namespace: NamespaceId,
	pub name: String,
	pub procedure_id: ProcedureId,
	pub protocol: BindingProtocol,
	pub format: BindingFormat,
}

impl Binding {
	pub fn id(&self) -> BindingId {
		self.id
	}

	pub fn namespace(&self) -> NamespaceId {
		self.namespace
	}

	pub fn procedure_id(&self) -> ProcedureId {
		self.procedure_id
	}
}
