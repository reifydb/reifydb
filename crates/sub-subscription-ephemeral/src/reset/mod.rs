// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Weak};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::event::{
	EventListener,
	catalog::{AccessChangedEvent, AccessScope, CatalogChangedEvent, CatalogChangedEventPayload},
};
use reifydb_model::{
	common::CommitVersion,
	error::diagnostic::{
		ephemeral_subscription::{
			ephemeral_subscription_access_changed, ephemeral_subscription_catalog_changed,
		},
		flow::flow_view_poisoned,
	},
	interface::catalog::{
		id::{ephemeral_subscription::EphemeralSubscriptionId, object::ViewId},
		object::ObjectId,
	},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{error::Diagnostic, value::identity::IdentityId};

use crate::subsystem::service::EphemeralSubscriptionState;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResetScope {
	Everyone,
	Identities(Vec<IdentityId>),
	Readers(ObjectId),
}

#[derive(Debug, Default)]
struct ResetVersions {
	everyone: Option<CommitVersion>,
	identities: HashMap<IdentityId, CommitVersion>,
	objects: HashMap<ObjectId, CommitVersion>,
}

#[derive(Debug, Default)]
pub(crate) struct Resets {
	owners: Mutex<HashMap<EphemeralSubscriptionId, IdentityId>>,
	versions: Mutex<ResetVersions>,
}

impl Resets {
	pub(crate) fn own(&self, id: EphemeralSubscriptionId, owner: IdentityId) {
		self.owners.lock().insert(id, owner);
	}

	pub(crate) fn disown(&self, id: &EphemeralSubscriptionId) {
		self.owners.lock().remove(id);
	}

	pub(crate) fn owned_by(&self, identities: &[IdentityId]) -> Vec<EphemeralSubscriptionId> {
		self.owners.lock().iter().filter(|(_, owner)| identities.contains(owner)).map(|(id, _)| *id).collect()
	}

	pub(crate) fn record(&self, version: CommitVersion, scope: &ResetScope) {
		let mut versions = self.versions.lock();
		match scope {
			ResetScope::Everyone => versions.everyone = versions.everyone.max(Some(version)),
			ResetScope::Identities(identities) => {
				for identity in identities {
					let newest = versions.identities.entry(*identity).or_insert(version);
					*newest = version.max(*newest);
				}
			}
			ResetScope::Readers(object) => {
				let newest = versions.objects.entry(*object).or_insert(version);
				*newest = version.max(*newest);
			}
		}
	}

	pub(crate) fn happened_after(&self, read_at: CommitVersion, owner: IdentityId, objects: &[ObjectId]) -> bool {
		let versions = self.versions.lock();
		let missed = |version: &CommitVersion| *version > read_at;
		versions.everyone.as_ref().is_some_and(missed)
			|| versions.identities.get(&owner).is_some_and(missed)
			|| objects.iter().filter_map(|object| versions.objects.get(object)).any(missed)
	}

	pub(crate) fn forget_until(&self, version: CommitVersion) {
		let mut versions = self.versions.lock();
		versions.everyone = versions.everyone.filter(|reset| *reset > version);
		versions.identities.retain(|_, reset| *reset > version);
		versions.objects.retain(|_, reset| *reset > version);
	}
}

#[derive(Clone)]
pub(crate) struct ResetListener {
	pub(crate) state: Weak<EphemeralSubscriptionState>,
	pub(crate) catalog: Catalog,
}

impl ResetListener {
	pub(crate) fn reset(&self, version: CommitVersion, scope: ResetScope, reason: Diagnostic) {
		let Some(state) = self.state.upgrade() else {
			return;
		};
		state.resets.forget_until(state.multi.query_done_until());
		state.resets.record(version, &scope);
		let ended = match &scope {
			ResetScope::Everyone => state.store.active_ephemeral_subscriptions(),
			ResetScope::Identities(identities) => state.resets.owned_by(identities),
			ResetScope::Readers(object) => state.subscribed.readers_of(object),
		};
		state.end(&ended, reason);
	}

	fn view_poisoned(&self, view: ViewId, reason: &str) -> Diagnostic {
		let cache = self.catalog.cache();
		let found = cache.find_view(view);
		let namespace = found.as_ref().and_then(|found| cache.find_namespace(found.namespace()));
		match (namespace, found) {
			(Some(namespace), Some(found)) => flow_view_poisoned(namespace.name(), found.name(), reason),
			_ => ephemeral_subscription_catalog_changed(),
		}
	}
}

impl EventListener<CatalogChangedEvent> for ResetListener {
	fn on(&self, event: &CatalogChangedEvent) {
		let poisoned: Vec<(ViewId, &str)> = event
			.payloads()
			.iter()
			.filter_map(|payload| match payload {
				CatalogChangedEventPayload::FlowPoisoned {
					view,
					reason,
				} => Some((*view, reason.as_str())),
				CatalogChangedEventPayload::SourceCreated {
					..
				} => None,
			})
			.collect();
		if poisoned.is_empty() {
			self.reset(*event.version(), ResetScope::Everyone, ephemeral_subscription_catalog_changed());
			return;
		}
		for (view, reason) in poisoned {
			self.reset(
				*event.version(),
				ResetScope::Readers(ObjectId::view(view)),
				self.view_poisoned(view, reason),
			);
		}
	}
}

impl EventListener<AccessChangedEvent> for ResetListener {
	fn on(&self, event: &AccessChangedEvent) {
		let (scope, reason) = match event.scope() {
			AccessScope::Everyone => (ResetScope::Everyone, ephemeral_subscription_catalog_changed()),
			AccessScope::Identities(identities) => {
				(ResetScope::Identities(identities.clone()), ephemeral_subscription_access_changed())
			}
		};
		self.reset(*event.version(), scope, reason);
	}
}

#[cfg(test)]
mod tests;
