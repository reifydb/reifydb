// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::profiler::ProfilerCategoryId;
use serde::{Deserialize, Serialize};
use tracing::{Level, level_filters::LevelFilter};

pub const CATEGORY_COUNT: usize = 22;
pub const ALL_CATEGORIES: [ProfilerCategory; CATEGORY_COUNT] = [
	ProfilerCategory::Query,
	ProfilerCategory::Txn,
	ProfilerCategory::Storage,
	ProfilerCategory::Plan,
	ProfilerCategory::Flow,
	ProfilerCategory::EphemeralSubscription,
	ProfilerCategory::Server,
	ProfilerCategory::Wire,
	ProfilerCategory::Auth,
	ProfilerCategory::Catalog,
	ProfilerCategory::Engine,
	ProfilerCategory::Mutate,
	ProfilerCategory::Transport,
	ProfilerCategory::Task,
	ProfilerCategory::Policy,
	ProfilerCategory::ExternC,
	ProfilerCategory::Cache,
	ProfilerCategory::RowShape,
	ProfilerCategory::Api,
	ProfilerCategory::Actor,
	ProfilerCategory::Lifecycle,
	ProfilerCategory::Queue,
];

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProfilerCategory {
	Query = 0,
	Txn = 1,
	Storage = 2,
	Plan = 3,
	Flow = 4,
	EphemeralSubscription = 5,
	Server = 6,
	Wire = 7,
	Auth = 8,
	Catalog = 9,
	Engine = 10,
	Mutate = 11,
	Transport = 12,
	Task = 13,
	Policy = 14,
	ExternC = 15,
	Cache = 16,
	RowShape = 17,
	Api = 18,
	Actor = 19,
	Lifecycle = 20,
	Queue = 21,
}

impl ProfilerCategory {
	pub const fn as_id(self) -> ProfilerCategoryId {
		ProfilerCategoryId(self as u8)
	}

	pub const fn from_id(id: ProfilerCategoryId) -> Option<Self> {
		match id.0 {
			0 => Some(ProfilerCategory::Query),
			1 => Some(ProfilerCategory::Txn),
			2 => Some(ProfilerCategory::Storage),
			3 => Some(ProfilerCategory::Plan),
			4 => Some(ProfilerCategory::Flow),
			5 => Some(ProfilerCategory::EphemeralSubscription),
			6 => Some(ProfilerCategory::Server),
			7 => Some(ProfilerCategory::Wire),
			8 => Some(ProfilerCategory::Auth),
			9 => Some(ProfilerCategory::Catalog),
			10 => Some(ProfilerCategory::Engine),
			11 => Some(ProfilerCategory::Mutate),
			12 => Some(ProfilerCategory::Transport),
			13 => Some(ProfilerCategory::Task),
			14 => Some(ProfilerCategory::Policy),
			15 => Some(ProfilerCategory::ExternC),
			16 => Some(ProfilerCategory::Cache),
			17 => Some(ProfilerCategory::RowShape),
			18 => Some(ProfilerCategory::Api),
			19 => Some(ProfilerCategory::Actor),
			20 => Some(ProfilerCategory::Lifecycle),
			21 => Some(ProfilerCategory::Queue),
			_ => None,
		}
	}

	pub fn from_span_name(name: &str) -> Option<Self> {
		if name.starts_with("flow::extern_c::") {
			Some(ProfilerCategory::ExternC)
		} else if name.starts_with("flow::") {
			Some(ProfilerCategory::Flow)
		} else if name.starts_with("transaction::") {
			Some(ProfilerCategory::Txn)
		} else if name.starts_with("store::single::")
			|| name.starts_with("store::multi::")
			|| name.starts_with("store::operator::")
			|| name.starts_with("drop::")
		{
			Some(ProfilerCategory::Storage)
		} else if name.starts_with("volcano::") || name.starts_with("vm::") {
			Some(ProfilerCategory::Query)
		} else if name.starts_with("rql::") {
			Some(ProfilerCategory::Plan)
		} else if name.starts_with("catalog::") {
			Some(ProfilerCategory::Catalog)
		} else if name.starts_with("cache::") {
			Some(ProfilerCategory::Cache)
		} else if name.starts_with("shape_store::") || name.starts_with("row_shape_registry::") {
			Some(ProfilerCategory::RowShape)
		} else if name.starts_with("api::") {
			Some(ProfilerCategory::Api)
		} else if name.starts_with("actor::") {
			Some(ProfilerCategory::Actor)
		} else if name.starts_with("queue::") {
			Some(ProfilerCategory::Queue)
		} else if name.starts_with("ephemeral_subscription::") {
			Some(ProfilerCategory::EphemeralSubscription)
		} else if name.starts_with("server::") {
			Some(ProfilerCategory::Server)
		} else if name.starts_with("wire::") {
			Some(ProfilerCategory::Wire)
		} else if name.starts_with("auth::") {
			Some(ProfilerCategory::Auth)
		} else if name.starts_with("engine::")
			|| name.starts_with("executor::")
			|| name.starts_with("session::")
		{
			Some(ProfilerCategory::Engine)
		} else if name.starts_with("mutate::") {
			Some(ProfilerCategory::Mutate)
		} else if name.starts_with("http::") || name.starts_with("dispatch::") {
			Some(ProfilerCategory::Transport)
		} else if name.starts_with("lifecycle::") {
			Some(ProfilerCategory::Lifecycle)
		} else if name.starts_with("task::") {
			Some(ProfilerCategory::Task)
		} else if name.starts_with("policy::") {
			Some(ProfilerCategory::Policy)
		} else if name.starts_with("extern_c::")
			|| name.starts_with("procedure::")
			|| name.starts_with("transform::")
		{
			Some(ProfilerCategory::ExternC)
		} else {
			None
		}
	}

	pub const fn name(self) -> &'static str {
		match self {
			ProfilerCategory::Query => "query",
			ProfilerCategory::Txn => "txn",
			ProfilerCategory::Storage => "storage",
			ProfilerCategory::Plan => "plan",
			ProfilerCategory::Flow => "flow",
			ProfilerCategory::EphemeralSubscription => "ephemeral_subscription",
			ProfilerCategory::Server => "server",
			ProfilerCategory::Wire => "wire",
			ProfilerCategory::Auth => "auth",
			ProfilerCategory::Catalog => "catalog",
			ProfilerCategory::Engine => "engine",
			ProfilerCategory::Mutate => "mutate",
			ProfilerCategory::Transport => "transport",
			ProfilerCategory::Task => "task",
			ProfilerCategory::Policy => "policy",
			ProfilerCategory::ExternC => "extern_c",
			ProfilerCategory::Cache => "cache",
			ProfilerCategory::RowShape => "row_shape",
			ProfilerCategory::Api => "api",
			ProfilerCategory::Actor => "actor",
			ProfilerCategory::Lifecycle => "lifecycle",
			ProfilerCategory::Queue => "queue",
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProfilerLevel {
	Trace,
	Debug,
	Info,
	Warn,
	Error,
}

impl ProfilerLevel {
	pub fn as_level_filter(self) -> LevelFilter {
		match self {
			ProfilerLevel::Trace => LevelFilter::TRACE,
			ProfilerLevel::Debug => LevelFilter::DEBUG,
			ProfilerLevel::Info => LevelFilter::INFO,
			ProfilerLevel::Warn => LevelFilter::WARN,
			ProfilerLevel::Error => LevelFilter::ERROR,
		}
	}

	pub fn admits(self, level: &Level) -> bool {
		*level <= self.as_level_filter()
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CategorySet {
	levels: [Option<ProfilerLevel>; CATEGORY_COUNT],
}

impl CategorySet {
	pub const fn empty() -> Self {
		Self {
			levels: [None; CATEGORY_COUNT],
		}
	}

	pub const fn all() -> Self {
		Self::all_at(ProfilerLevel::Trace)
	}

	pub const fn all_at(level: ProfilerLevel) -> Self {
		Self {
			levels: [Some(level); CATEGORY_COUNT],
		}
	}

	pub fn contains(&self, c: ProfilerCategory) -> bool {
		self.levels[c as usize].is_some()
	}

	pub fn level_for(&self, c: ProfilerCategory) -> Option<ProfilerLevel> {
		self.levels[c as usize]
	}

	pub fn insert(&mut self, c: ProfilerCategory) {
		self.insert_at(c, ProfilerLevel::Trace);
	}

	pub fn insert_at(&mut self, c: ProfilerCategory, level: ProfilerLevel) {
		self.levels[c as usize] = Some(level);
	}

	pub fn remove(&mut self, c: ProfilerCategory) {
		self.levels[c as usize] = None;
	}

	pub fn with(mut self, c: ProfilerCategory) -> Self {
		self.insert(c);
		self
	}

	pub fn with_level(mut self, c: ProfilerCategory, level: ProfilerLevel) -> Self {
		self.insert_at(c, level);
		self
	}

	pub fn without(mut self, c: ProfilerCategory) -> Self {
		self.remove(c);
		self
	}

	pub fn is_empty(&self) -> bool {
		self.levels.iter().all(|l| l.is_none())
	}
}

#[cfg(test)]
mod tests;
