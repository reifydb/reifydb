// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::change::CatalogTrackChangeOperations;

use crate::transaction::admin::AdminTransaction;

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
pub mod migration;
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

impl CatalogTrackChangeOperations for AdminTransaction {}
