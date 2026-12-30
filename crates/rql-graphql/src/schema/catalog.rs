// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Display, Formatter};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::schema::{Schema, build::build};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visibility {
	Everything,
	WithReadPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftOut {
	pub object: String,
	pub reason: LeftOutReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeftOutReason {
	TypeNameTaken(String),
	FieldNameTaken(String),
	ReservedName,
	RemoteNamespace,
	EnumRelationship,
	NoType(ValueType),
}

impl Display for LeftOut {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let object = &self.object;
		match &self.reason {
			LeftOutReason::TypeNameTaken(name) => write!(f, "'{object}': the type name '{name}' is taken"),
			LeftOutReason::FieldNameTaken(name) => {
				write!(f, "'{object}': the field name '{name}' is taken")
			}
			LeftOutReason::ReservedName => {
				write!(f, "'{object}': GraphQL reserves names that start with '__'")
			}
			LeftOutReason::RemoteNamespace => write!(f, "'{object}': a remote namespace is not supported"),
			LeftOutReason::EnumRelationship => {
				write!(f, "'{object}': a relationship on an enum column is not supported")
			}
			LeftOutReason::NoType(ty) => write!(f, "'{object}': the type {ty} has no GraphQL type"),
		}
	}
}

impl Schema {
	pub fn from_catalog(
		catalog: &Catalog,
		tx: &mut Transaction<'_>,
		visibility: Visibility,
	) -> Result<Self, ValueError> {
		build(catalog, tx, visibility)
	}
}
