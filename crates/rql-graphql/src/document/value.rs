// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-value 7.2.1, src/lib.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use crate::document::{ValueId, position::Positioned};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Name(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
	Variable(Name),
	Number(String),
	String(String),
	Boolean(bool),
	Null,
	Enum(Name),
	List(Vec<ValueId>),
	Object(Vec<(Positioned<Name>, ValueId)>),
}
