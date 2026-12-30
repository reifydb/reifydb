// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod authentication;
pub mod authentication_method;
pub mod binding;
pub mod column_block;
pub mod config;
pub mod dictionary;
pub mod durable_subscription;
pub mod flow;
pub mod granted_role;
pub mod handler;
pub mod identity;
pub mod identity_attribute;
pub mod identity_attribute_value;
pub mod namespace;
pub mod policy;
pub mod primary_key;
pub mod procedure;
pub mod queue;
pub mod relationship;
pub mod ringbuffer;
pub mod role;
pub mod row_settings;
pub mod row_shape;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
pub mod view;
pub mod windowed_view_group;

use authentication::load_authentications;
use authentication_method::load_authentication_methods;
use binding::load_bindings;
use column_block::load_column_blocks;
use config::load_configs;
use dictionary::load_dictionaries;
use durable_subscription::load_durable_subscriptions;
use flow::load_flows;
use granted_role::load_granted_roles;
use handler::load_handlers;
use identity::load_identities;
use identity_attribute::load_identity_attributes;
use identity_attribute_value::load_identity_attribute_values;
use namespace::load_namespaces;
use policy::load_policies;
use primary_key::load_primary_keys;
use procedure::load_procedures;
use queue::load_queues;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use relationship::load_relationships;
use ringbuffer::load_ringbuffers;
use role::load_roles;
use row_settings::load_row_settings;
use row_shape::load_row_shapes;
use series::load_series;
use sink::load_sinks;
use source::load_sources;
use sumtype::load_sumtypes;
use table::load_tables;
use test::load_tests;
use view::load_views;
use windowed_view_group::load_windowed_view_groups;

use super::CatalogCache;

pub struct CatalogCacheLoader;

impl CatalogCacheLoader {
	pub fn load_all(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
		load_configs(rx, catalog)?;
		load_namespaces(rx, catalog)?;
		load_primary_keys(rx, catalog)?;

		load_row_shapes(rx, catalog)?;

		load_tables(rx, catalog)?;
		load_relationships(rx, catalog)?;
		load_views(rx, catalog)?;
		load_flows(rx, catalog)?;
		catalog.refresh_transactional_flows(rx.version());
		load_ringbuffers(rx, catalog)?;
		load_queues(rx, catalog)?;
		load_series(rx, catalog)?;

		load_row_settings(rx, catalog)?;

		load_dictionaries(rx, catalog)?;
		load_column_blocks(rx, catalog)?;
		load_sumtypes(rx, catalog)?;
		load_procedures(rx, catalog)?;
		load_handlers(rx, catalog)?;
		load_tests(rx, catalog)?;

		load_sources(rx, catalog)?;
		load_sinks(rx, catalog)?;
		load_windowed_view_groups(rx, catalog)?;
		load_durable_subscriptions(rx, catalog)?;

		load_identities(rx, catalog)?;
		load_authentications(rx, catalog)?;
		load_authentication_methods(rx, catalog)?;
		load_roles(rx, catalog)?;
		load_granted_roles(rx, catalog)?;
		load_identity_attributes(rx, catalog)?;
		load_identity_attribute_values(rx, catalog)?;
		load_policies(rx, catalog)?;

		load_bindings(rx, catalog)?;

		Ok(())
	}
}
