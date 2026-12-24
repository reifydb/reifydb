// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::interface::catalog::id::{object::NamespaceId, routine::TestId};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Test {
	pub id: TestId,
	pub namespace: NamespaceId,
	pub name: String,
	pub cases: Option<String>,
	pub body: String,
}
