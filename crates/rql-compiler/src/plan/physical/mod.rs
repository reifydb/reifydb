// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

pub(crate) mod compile;
pub(crate) mod join;
pub(crate) mod query;
pub(crate) mod remote;
pub(crate) mod scripting;
pub(crate) mod security;
pub(crate) mod source;
pub(crate) mod statement;
pub(crate) mod transform;

pub mod alter;
pub mod create;
pub mod drop;
pub mod mutate;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_rql_plan::nodes::create::{
	CreateDictionaryNode, CreateNamespaceNode, CreateQueueNode, CreateRingBufferNode, CreateTableNode,
};
use reifydb_value::fragment::Fragment;

pub(crate) struct Compiler {
	pub catalog: Catalog,
	pub lifted: Arc<[Fragment]>,
}
