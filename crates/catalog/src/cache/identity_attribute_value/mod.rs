// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::identity::{IdentityAttributeId, IdentityAttributeValue},
};
use reifydb_value::value::identity::IdentityId;

use crate::cache::{CatalogCache, MultiVersionIdentityAttributeValue};

impl CatalogCache {
	pub fn find_identity_attribute_value_at(
		&self,
		identity: IdentityId,
		attribute: IdentityAttributeId,
		version: CommitVersion,
	) -> Option<IdentityAttributeValue> {
		self.identity_attribute_values.get(&(identity, attribute)).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_identity_attribute_values_at(
		&self,
		identity: IdentityId,
		version: CommitVersion,
	) -> Vec<IdentityAttributeValue> {
		self.identity_attribute_values
			.iter()
			.filter(|entry| entry.key().0 == identity)
			.filter_map(|entry| entry.value().get(version))
			.collect()
	}

	pub fn find_identity_attribute_values_for_attribute_at(
		&self,
		attribute: IdentityAttributeId,
		version: CommitVersion,
	) -> Vec<IdentityAttributeValue> {
		self.identity_attribute_values
			.iter()
			.filter(|entry| entry.key().1 == attribute)
			.filter_map(|entry| entry.value().get(version))
			.collect()
	}

	pub fn set_identity_attribute_value(
		&self,
		identity: IdentityId,
		attribute: IdentityAttributeId,
		version: CommitVersion,
		value: Option<IdentityAttributeValue>,
	) {
		let _guard = self.write_lock.lock();
		let key = (identity, attribute);
		let multi =
			self.identity_attribute_values.get_or_insert_with(key, MultiVersionIdentityAttributeValue::new);
		if let Some(new) = value {
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
mod tests;
