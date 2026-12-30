// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::name::{NameAllowed, QualifiedName},
	error::{CatalogError, kind::NameKind},
};
use reifydb_transaction_api::{
	interceptor::target::{HookKind, HookTarget},
	transaction::Transaction,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::CatalogImpl;

const ANY_HOLDER: NameKind = NameKind::Test;

impl CatalogImpl {
	pub fn check_hook_targets(&self, txn: &mut Transaction<'_>, targets: &[HookTarget]) -> Result<(), ValueError> {
		for target in targets {
			let Some((parent, name)) = target.path.rsplit_once("::") else {
				continue;
			};
			let Some(namespace) = self.find_namespace_by_name(txn, parent)? else {
				continue;
			};
			if target.kind == HookKind::Namespace
				&& self.find_namespace_by_name(txn, &target.path)?.is_some()
			{
				continue;
			}
			let holder =
				self.find_name_holder(txn, namespace.id(), name, ANY_HOLDER, NameAllowed::default())?;
			if let Some(actual) = holder
				&& !fits(target.kind, actual)
			{
				return Err(mismatch(target, actual, Fragment::internal(name)));
			}
		}
		Ok(())
	}

	pub(crate) fn reject_hook_mismatch(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
		allowed: NameAllowed,
	) -> Result<(), ValueError> {
		let shares_its_owners_name = allowed.view.is_some() || allowed.namespace.is_some();
		let targets = match self.cache.hook_targets.get() {
			Some(targets) if !targets.is_empty() && !shares_its_owners_name => targets,
			_ => return Ok(()),
		};
		let Some(parent) = self.find_namespace(txn, target.namespace)? else {
			return Ok(());
		};
		let path = format!("{}::{}", parent.name(), target.name.text());
		match targets.iter().find(|hook| hook.path == path && !fits(hook.kind, creating)) {
			Some(hook) => Err(mismatch(hook, creating, target.name.clone())),
			None => Ok(()),
		}
	}
}

fn hooked_kind(kind: HookKind) -> NameKind {
	match kind {
		HookKind::Table | HookKind::TableRow => NameKind::Table,
		HookKind::RingBuffer | HookKind::RingBufferRow => NameKind::RingBuffer,
		HookKind::View => NameKind::View,
		HookKind::Namespace => NameKind::Namespace,
	}
}

fn fits(kind: HookKind, actual: NameKind) -> bool {
	hooked_kind(kind) == actual || (kind == HookKind::Namespace && actual == NameKind::WindowedViewGroup)
}

fn mismatch(hook: &HookTarget, actual: NameKind, fragment: Fragment) -> ValueError {
	CatalogError::HookKindMismatch {
		hook: hooked_kind(hook.kind),
		path: hook.path.clone(),
		actual,
		fragment,
	}
	.into()
}
