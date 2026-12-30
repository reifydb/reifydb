// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
use std::collections::hash_map::Entry;
use std::{
	collections::HashMap,
	fmt::{Display, Formatter, Result as FmtResult},
	path::PathBuf,
	sync::Arc,
};

use reifydb_core::event::operator::{OperatorColumn, OperatorLoadedEvent, OperatorShim};
use reifydb_flow_async::operator::BoxedHostOperator;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, flow::to_bitmask},
	operator_with::ApplyWith,
};
use reifydb_sdk::flow::port::{OperatorDescriptor, PortColumn};
use reifydb_value::{config::ExtensionParams, error::ValueError};
#[cfg(reifydb_target = "host")]
use tracing::error;

pub(crate) type OperatorFactory =
	Arc<dyn Fn(OperatorId, &ExtensionParams, &ApplyWith) -> Result<BoxedHostOperator, ValueError> + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperatorSource {
	Native(&'static str),
	Plugin {
		shim: OperatorShim,
		abi: u64,
		path: PathBuf,
	},
}

impl Display for OperatorSource {
	fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
		match self {
			OperatorSource::Native(type_name) => write!(f, "native operator {type_name}"),
			OperatorSource::Plugin {
				path,
				..
			} => write!(f, "plugin {}", path.display()),
		}
	}
}

#[derive(Clone)]
pub struct CustomOperatorEntry {
	pub descriptor: OperatorDescriptor,
	pub source: OperatorSource,
	pub factory: OperatorFactory,
}

impl CustomOperatorEntry {
	pub(crate) fn loaded_event(&self) -> OperatorLoadedEvent {
		let (path, shim, abi) = match &self.source {
			OperatorSource::Native(_) => (PathBuf::new(), OperatorShim::Native, None),
			OperatorSource::Plugin {
				shim,
				abi,
				path,
			} => (path.clone(), *shim, Some(*abi)),
		};
		OperatorLoadedEvent::new(
			self.descriptor.name.clone(),
			path,
			shim,
			abi,
			self.descriptor.version.clone(),
			self.descriptor.description.clone(),
			self.descriptor.parameters.clone(),
			event_columns(&self.descriptor.input),
			event_columns(&self.descriptor.output),
			to_bitmask(&self.descriptor.capabilities),
			self.descriptor.class,
			self.descriptor.window,
		)
	}
}

fn event_columns(columns: &[PortColumn]) -> Vec<OperatorColumn> {
	columns.iter()
		.map(|column| OperatorColumn {
			name: column.name.clone(),
			field_type: column.type_constraint.clone(),
			description: column.description.clone(),
		})
		.collect()
}

#[cfg(reifydb_target = "host")]
#[derive(Clone)]
struct SkippedOperator {
	name: String,
	source: OperatorSource,
	winner: OperatorSource,
}

#[derive(Clone, Default)]
pub struct CustomOperators {
	entries: Arc<HashMap<String, CustomOperatorEntry>>,
	#[cfg(reifydb_target = "host")]
	skipped: Vec<SkippedOperator>,
}

impl CustomOperators {
	#[cfg(reifydb_target = "host")]
	pub(crate) fn register(&mut self, entry: CustomOperatorEntry) {
		let name = entry.descriptor.name.clone();
		match Arc::make_mut(&mut self.entries).entry(name) {
			Entry::Vacant(vacant) => {
				vacant.insert(entry);
			}
			Entry::Occupied(winner) => self.skipped.push(SkippedOperator {
				name: winner.key().clone(),
				source: entry.source,
				winner: winner.get().source.clone(),
			}),
		}
	}

	#[cfg(reifydb_target = "host")]
	pub(crate) fn report_skipped(&mut self) {
		for skipped in self.skipped.drain(..) {
			error!(
				"flow operator {} from {} is skipped: {} already registered that name",
				skipped.name, skipped.source, skipped.winner
			);
		}
	}

	pub(crate) fn get(&self, name: &str) -> Option<&CustomOperatorEntry> {
		self.entries.get(name)
	}

	pub(crate) fn iter(&self) -> impl Iterator<Item = &CustomOperatorEntry> {
		self.entries.values()
	}
}

#[cfg(test)]
pub(crate) mod tests;
