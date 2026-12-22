// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	error::diagnostic::flow::flow_subsystem_required,
	interface::catalog::{id::object::NamespaceId, view::ViewKind},
	key::system::{SystemVersion, SystemVersionKey},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_multi::MultiStore;
use reifydb_transaction::{single::SingleTransaction, transaction::Transaction};
use reifydb_value::{error::ValueError, params::Params, value::identity::IdentityId};
use tracing::info;

use crate::MigrationStatement;

const CURRENT_STORAGE_VERSION: u8 = 0x01;

pub(crate) fn ensure_storage_version(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
) -> Result<(), ValueError> {
	let key = SystemVersionKey {
		version: SystemVersion::Storage,
	};

	let mut tx = single.begin_command(ctx, [&key.encode()])?;

	match tx.get(from_ref(&key))?.remove(0) {
		None => {
			tx.set(vec![(key.clone(), EncodedPodRow::new(&[CURRENT_STORAGE_VERSION]).into_bytes())])?;
		}
		Some(single) => {
			let version = EncodedPodRow::view(&single.bytes).body();
			assert_eq!([CURRENT_STORAGE_VERSION], version, "Storage version mismatch");
		}
	};

	tx.commit()?;

	Ok(())
}

/// This tuning must be in effect before migrations run. Lifecycle actors belong to the lifecycle
/// subsystem, not to this phase.
pub(crate) fn configure_store(engine: &StandardEngine) -> Result<(), ValueError> {
	let store = match engine.multi_owned().store() {
		MultiStore::Standard(s) => s.clone(),
	};

	let catalog = engine.catalog();

	store.set_row_settings_provider(Arc::new(catalog.clone()));

	Ok(())
}

pub(crate) fn require_flow(engine: &StandardEngine) -> Result<(), ValueError> {
	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::system())?;
	let mut txn = Transaction::Query(&mut query);

	let deferred_views = catalog
		.list_views_all(&mut txn)?
		.iter()
		.filter(|view| {
			view.kind() == ViewKind::Deferred && view.namespace() != NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE
		})
		.count();
	let durable_subscriptions = catalog.list_durable_subscriptions_all(&mut txn)?.len();

	if deferred_views + durable_subscriptions > 0 {
		return Err(ValueError(Box::new(flow_subsystem_required(deferred_views, durable_subscriptions))));
	}
	Ok(())
}

/// Registration is a no-op for an already-registered name whose content hash is unchanged, and
/// fails with `MigrationHashMismatch` when the content has changed since registration.
pub(crate) fn apply_migrations(engine: &StandardEngine, migrations: &[MigrationStatement]) -> Result<(), ValueError> {
	if migrations.is_empty() {
		return Ok(());
	}

	info!("Applying {} registered migrations", migrations.len());

	for migration in migrations {
		match migration {
			MigrationStatement::Wrapped {
				name,
				body,
				rollback_body,
			} => {
				let mut rql = format!("CREATE MIGRATION '{}' {{", name);
				rql.push_str(body);
				rql.push('}');
				if let Some(rollback) = rollback_body.as_deref() {
					rql.push_str(" ROLLBACK {");
					rql.push_str(rollback);
					rql.push('}');
				}
				rql.push(';');
				run_admin_system(engine, &rql)?;
				info!("Registered migration '{}'", name);
			}
			MigrationStatement::Raw(stmt) => {
				run_admin_system(engine, stmt)?;
				info!("Registered raw migration statement ({} bytes)", stmt.len());
			}
		}
	}

	info!("Running MIGRATE to apply pending migrations");
	let result = engine.admin_as(IdentityId::system(), "MIGRATE;", Params::None);
	if let Some(e) = result.error {
		return Err(e);
	}
	if let Some(frame) = result.frames.first()
		&& let Ok(Some(count)) = frame.get::<u32>("migrations_applied", 0)
	{
		info!("Applied {} pending migrations", count);
	}

	Ok(())
}

fn run_admin_system(engine: &StandardEngine, rql: &str) -> Result<(), ValueError> {
	let result = engine.admin_as(IdentityId::system(), rql, Params::None);
	match result.error {
		Some(e) => Err(e),
		None => Ok(()),
	}
}
