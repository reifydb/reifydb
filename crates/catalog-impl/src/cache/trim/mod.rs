// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use crossbeam_skiplist::SkipMap;
use reifydb_core::util::multi::MultiVersionContainer;
use reifydb_model::common::CommitVersion;

use crate::cache::{CatalogCache, CatalogCacheInner};

impl CatalogCache {
	pub fn trim(&self, cutoff: CommitVersion) -> usize {
		let _guard = self.write_lock.lock();
		let removed = self.trim_maps(cutoff);
		for entry in self.primary_keys_by_object.iter() {
			if !self.primary_keys.contains_key(entry.value()) {
				entry.remove();
			}
		}
		removed
	}

	fn trim_maps(&self, cutoff: CommitVersion) -> usize {
		let CatalogCacheInner {
			hook_targets: _,
			bindings,
			bindings_by_procedure: _,
			bindings_by_name: _,
			bindings_by_grpc_name: _,
			bindings_by_ws_name: _,
			bindings_http: _,
			configs,
			#[cfg(reifydb_assertions)]
				pending_config_overrides: _,
			namespaces,
			namespaces_by_name: _,
			tables,
			tables_by_name: _,
			views,
			views_by_name: _,
			flows,
			flows_by_name: _,
			transactional_flows,
			procedures,
			procedures_by_name,
			procedures_by_variant,
			tests: _,
			tests_by_name: _,
			primary_keys,
			primary_keys_by_object: _,
			row_settings,
			relationships,
			relationships_by_name: _,
			dictionaries,
			dictionaries_by_name: _,
			sumtypes,
			sumtypes_by_name: _,
			queues,
			queues_by_name: _,
			ringbuffers,
			ringbuffers_by_name: _,
			series,
			series_by_name: _,
			handlers,
			handlers_by_name,
			identities,
			identities_by_name: _,
			roles,
			roles_by_name: _,
			granted_roles,
			identity_attributes,
			identity_attributes_by_name: _,
			identity_attribute_values,
			authentications,
			authentications_by_identity_method: _,
			authentication_methods,
			authentication_methods_by_name: _,
			policies,
			policies_by_name: _,
			policy_operations: _,
			migrations,
			migrations_by_name: _,
			migration_events,
			sources,
			sources_by_name: _,
			sinks,
			sinks_by_name: _,
			windowed_view_groups,
			windowed_view_groups_by_name: _,
			durable_subscriptions,
			durable_subscriptions_by_name: _,
			vtable_user: _,
			vtable_user_by_name: _,
			row_shapes: _,
			column_blocks,
			column_blocks_for_series: _,
			row_sequences: _,
			write_lock: _,
		} = &**self;

		transactional_flows.trim(cutoff)
			+ trim_map(bindings, cutoff)
			+ trim_map(configs, cutoff)
			+ trim_map(namespaces, cutoff)
			+ trim_map(tables, cutoff)
			+ trim_map(views, cutoff)
			+ trim_map(flows, cutoff)
			+ trim_map(procedures, cutoff)
			+ trim_map(procedures_by_name, cutoff)
			+ trim_map(procedures_by_variant, cutoff)
			+ trim_map(primary_keys, cutoff)
			+ trim_map(row_settings, cutoff)
			+ trim_map(relationships, cutoff)
			+ trim_map(dictionaries, cutoff)
			+ trim_map(sumtypes, cutoff)
			+ trim_map(queues, cutoff)
			+ trim_map(ringbuffers, cutoff)
			+ trim_map(series, cutoff)
			+ trim_map(handlers, cutoff)
			+ trim_map(handlers_by_name, cutoff)
			+ trim_map(identities, cutoff)
			+ trim_map(roles, cutoff)
			+ trim_map(granted_roles, cutoff)
			+ trim_map(identity_attributes, cutoff)
			+ trim_map(identity_attribute_values, cutoff)
			+ trim_map(authentications, cutoff)
			+ trim_map(authentication_methods, cutoff)
			+ trim_map(policies, cutoff)
			+ trim_map(migrations, cutoff)
			+ trim_map(migration_events, cutoff)
			+ trim_map(sources, cutoff)
			+ trim_map(sinks, cutoff)
			+ trim_map(windowed_view_groups, cutoff)
			+ trim_map(durable_subscriptions, cutoff)
			+ trim_map(column_blocks, cutoff)
	}
}

fn trim_map<K, T>(map: &SkipMap<K, MultiVersionContainer<T>>, cutoff: CommitVersion) -> usize
where
	K: Ord + Send + 'static,
	T: Debug + Clone + Send + Sync + 'static,
{
	let mut removed = 0;
	for entry in map.iter() {
		removed += entry.value().trim(cutoff);
		if entry.value().is_empty() {
			entry.remove();
		}
	}
	removed
}

#[cfg(test)]
mod tests;
