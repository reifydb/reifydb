// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use thiserror::Error;

use crate::schema::Schema;

const WITHOUT_ADDRESS: [&str; 2] = ["default", "system"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Address {
	Everything,
	Namespace(String),
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum AddressError {
	#[error("'{0}' has no address of its own, use /graphql")]
	NotAnAddress(String),
	#[error("nothing can be read at '{0}': it does not exist, or no policy opens it")]
	NothingToRead(String),
}

impl Address {
	pub fn start(
		&self,
		catalog: &Catalog,
		tx: &mut Transaction<'_>,
	) -> Result<Result<NamespaceId, AddressError>, ValueError> {
		let path = match self {
			Address::Everything => return Ok(Ok(NamespaceId::ROOT)),
			Address::Namespace(path) => path,
		};
		let first = path.split("::").next().unwrap_or(path);
		if WITHOUT_ADDRESS.contains(&first) {
			return Ok(Err(AddressError::NotAnAddress(first.to_string())));
		}
		let found = catalog.find_namespace_by_path(tx, path)?;
		Ok(found.map(|namespace| namespace.id()).ok_or_else(|| AddressError::NothingToRead(path.clone())))
	}

	pub fn check(&self, schema: &Schema) -> Result<(), AddressError> {
		match self {
			Address::Namespace(path) if schema.is_empty() => Err(AddressError::NothingToRead(path.clone())),
			_ => Ok(()),
		}
	}
}
