// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::interface::catalog::id::{connector::SinkId, object::NamespaceId};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sink {
	pub id: SinkId,
	pub namespace: NamespaceId,
	pub name: String,
	pub source_namespace: NamespaceId,
	pub source_name: String,
	pub connector: String,
	pub config: Vec<(String, String)>,
}
