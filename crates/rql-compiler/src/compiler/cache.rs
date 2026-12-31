// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, fmt::Debug, sync::Arc};

use reifydb_core::event::catalog::CatalogStamp;
use reifydb_model::common::CommitVersion;
use reifydb_rql_plan::compile::{Compiled, position::ShapeSpans};
use reifydb_rql_syntax::token::masked::{ChunkLex, ShapeHash};
use reifydb_runtime::cache::sync::SyncLru;
use reifydb_value::{
	byte_size::ByteSize,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
	value::identity::IdentityId,
};

const PLAN_BYTES: usize = 4096;
const TOKEN_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PlanClass {
	Privileged,
	Policy,
}

impl PlanClass {
	pub(crate) fn of(identity: IdentityId) -> Self {
		if identity.is_privileged() {
			PlanClass::Privileged
		} else {
			PlanClass::Policy
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ShapeKey {
	pub masked: ShapeHash,
	pub class: PlanClass,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PlanKey {
	pub shape: ShapeKey,
	pub guarded: Hash128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ExactKey {
	pub text: Hash128,
	pub class: PlanClass,
}

#[derive(Debug, Clone)]
pub(crate) struct ShapeGuard {
	pub structural: Arc<[u32]>,
}

impl ShapeGuard {
	pub(crate) fn key(&self, shape: ShapeKey, chunk: &ChunkLex) -> PlanKey {
		let mut buffer = Vec::new();
		for index in self.structural.iter().copied() {
			let entries = chunk.entries(index);
			buffer.extend_from_slice(&index.to_le_bytes());
			buffer.extend_from_slice(&entries.to_le_bytes());
			for entry in 0..entries {
				let value = chunk.value(index, entry);
				buffer.push(opening_quote(value));
				buffer.extend_from_slice(&(value.text().len() as u32).to_le_bytes());
				buffer.extend_from_slice(value.text().as_bytes());
			}
		}
		PlanKey {
			shape,
			guarded: xxh3_128(&buffer),
		}
	}
}

fn opening_quote(literal: &Fragment) -> u8 {
	let Fragment::Statement {
		source,
		range,
		..
	} = literal
	else {
		panic!("a lifted literal must point into its query");
	};
	let before = source.as_bytes()[..range.start as usize].last().copied();
	before.filter(|byte| matches!(byte, b'\'' | b'"' | b'`')).unwrap_or(0)
}

#[derive(Debug, Clone)]
pub(crate) struct CachedCompiled {
	pub compiled: Compiled,
	pub has_lifted: bool,
}

#[derive(Debug)]
pub(crate) struct CachedPlan {
	pub stamp: CommitVersion,
	pub source: Arc<str>,
	pub spans: Arc<ShapeSpans>,
	pub units: Vec<CachedCompiled>,
}

#[derive(Debug, Clone)]
pub(crate) struct ExactPlan {
	pub stamp: CommitVersion,
	pub units: Arc<Vec<Compiled>>,
	pub bytes: usize,
}

pub(crate) fn plan_bytes(source: &str, tokens: usize) -> usize {
	PLAN_BYTES + source.len() + tokens * TOKEN_BYTES
}

fn cached_plan_bytes(_: &PlanKey, plan: &Arc<CachedPlan>) -> usize {
	plan_bytes(&plan.source, plan.spans.spans.len())
}

fn exact_plan_bytes(_: &ExactKey, plan: &ExactPlan) -> usize {
	plan.bytes
}

pub(crate) struct PlanCache {
	pub guards: SyncLru<ShapeKey, ShapeGuard>,
	pub plans: SyncLru<PlanKey, Arc<CachedPlan>>,
	pub exact: SyncLru<ExactKey, ExactPlan>,
}

impl PlanCache {
	pub(crate) fn new(capacity: usize, budget: ByteSize) -> Self {
		let half = ByteSize::from_bytes(budget.as_bytes() / 2);
		Self {
			guards: SyncLru::new(capacity),
			plans: SyncLru::weighted(capacity, half, cached_plan_bytes),
			exact: SyncLru::weighted(capacity, half, exact_plan_bytes),
		}
	}

	pub(crate) fn fresh(
		&self,
		stamp: &CatalogStamp,
		tx_version: CommitVersion,
		class: PlanClass,
		chunk: &ChunkLex,
	) -> Option<Arc<CachedPlan>> {
		let shape = ShapeKey {
			masked: chunk.key,
			class,
		};
		let guard = self.guards.get(&shape)?;
		self.plans.get(&guard.key(shape, chunk)).filter(|plan| stamp.may_use(plan.stamp, tx_version))
	}

	pub(crate) fn clear(&self) {
		self.guards.clear();
		self.plans.clear();
		self.exact.clear();
	}
}

impl Debug for PlanCache {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PlanCache")
			.field("guards", &self.guards.len())
			.field("plans", &self.plans.len())
			.field("exact", &self.exact.len())
			.finish()
	}
}
