// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_core::event::catalog::{AccessScope, CatalogChangedEventPayload};
use reifydb_value::value::identity::IdentityId;

use crate::change::{TransactionalCatalogChanges, entry::OperationType, operation::Operation};

impl TransactionalCatalogChanges {
	pub fn access_scope(&self) -> Option<AccessScope> {
		let created: HashSet<IdentityId> =
			self.log.iter()
				.filter_map(|operation| match operation {
					Operation::Identity {
						id,
						op: OperationType::Create,
					} => Some(*id),
					_ => None,
				})
				.collect();
		let mut changed: Vec<IdentityId> = Vec::new();
		for operation in &self.log {
			let identity = match operation {
				Operation::Role {
					..
				} => return Some(AccessScope::Everyone),
				Operation::IdentityAttribute {
					op,
					..
				} if *op != OperationType::Create => return Some(AccessScope::Everyone),
				Operation::Identity {
					id,
					..
				} => *id,
				Operation::GrantedRole {
					identity,
					..
				}
				| Operation::IdentityAttributeValue {
					identity,
					..
				} => *identity,
				_ => continue,
			};
			if !created.contains(&identity) && !changed.contains(&identity) {
				changed.push(identity);
			}
		}
		(!changed.is_empty()).then_some(AccessScope::Identities(changed))
	}

	pub fn catalog_payloads(&self) -> Vec<CatalogChangedEventPayload> {
		let created = self.source.iter().filter_map(|change| match (change.op, &change.post) {
			(OperationType::Create, Some(source)) => Some(CatalogChangedEventPayload::SourceCreated {
				source: source.clone(),
			}),
			_ => None,
		});
		created.chain(self.poisoned_views().unwrap_or_default()).collect()
	}

	fn poisoned_views(&self) -> Option<Vec<CatalogChangedEventPayload>> {
		if self.log
			.iter()
			.any(|operation| is_catalog_change(operation) && !matches!(operation, Operation::Flow { .. }))
		{
			return None;
		}
		let mut views = Vec::new();
		for change in &self.flow {
			let post = change.post.as_ref()?;
			let reason = post.flow.status.reason()?;
			views.extend(post.dag.sink_views().map(|view| CatalogChangedEventPayload::FlowPoisoned {
				view,
				reason: reason.to_string(),
			}));
		}
		Some(views)
	}

	pub fn has_catalog_changes(&self) -> bool {
		self.log.iter().any(is_catalog_change)
	}
}

fn is_catalog_change(operation: &Operation) -> bool {
	!matches!(
		operation,
		Operation::ColumnBlock { .. }
			| Operation::Test { .. }
			| Operation::Identity { .. }
			| Operation::Authentication { .. }
			| Operation::AuthenticationMethod { .. }
			| Operation::Role { .. }
			| Operation::GrantedRole { .. }
			| Operation::IdentityAttribute { .. }
			| Operation::IdentityAttributeValue { .. }
	)
}
