// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod diagnostic;

use std::{error, fmt};

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
	value::value_type::ValueType,
};

#[derive(Debug, thiserror::Error)]
pub enum RqlError {
	#[error("changes cannot run with this WITH block: {reason}")]
	ChangesWithRefused {
		reason: String,
		fragment: Fragment,
	},

	#[error("Slide must be smaller than window duration")]
	WindowSlideTooLarge {
		fragment: Fragment,
		slide_value: String,
		window_value: String,
	},

	#[error("Slide is too small for the window")]
	WindowSlideTooSmall {
		fragment: Fragment,
		slide_value: String,
		window_value: String,
		windows: u64,
		max: u64,
	},

	#[error("Slide must be a positive value")]
	WindowSlideNotPositive {
		fragment: Fragment,
		window_value: String,
	},

	#[error("Incompatible slide type with window type")]
	WindowIncompatibleSlideType {
		fragment: Fragment,
		window_type: String,
		slide_type: String,
	},

	#[error("Immutable must be smaller than drop")]
	WindowImmutableNotSmallerThanDrop {
		fragment: Fragment,
		immutable_value: String,
		drop_value: String,
	},

	#[error("Immutable must be smaller than the window")]
	WindowImmutableNotSmallerThanWindow {
		fragment: Fragment,
		immutable_value: String,
		window_value: String,
	},

	#[error("Rolling window needs a pane")]
	WindowPaneRequired {
		fragment: Fragment,
		window_value: String,
	},

	#[error("Pane must not be larger than the window")]
	WindowPaneLargerThanWindow {
		fragment: Fragment,
		pane_value: String,
		window_value: String,
	},

	#[error("Pane must divide the window evenly")]
	WindowPaneNotDividingWindow {
		fragment: Fragment,
		pane_value: String,
		window_value: String,
	},

	#[error("Windowed view group members must have distinct durations")]
	WindowedViewGroupDuplicateDuration {
		duration: String,
		fragment: Fragment,
	},

	#[error("Windowed view group needs exactly one window")]
	WindowedViewGroupRequiresOneWindow {
		fragment: Fragment,
	},

	#[error("Windowed view group window must not set duration")]
	WindowedViewGroupWindowHasDuration {
		fragment: Fragment,
	},

	#[error("Windowed view group needs at least one member")]
	WindowedViewGroupNoMembers {
		fragment: Fragment,
	},

	#[error("Windowed view group window must not set immutable")]
	WindowedViewGroupWindowHasImmutable {
		fragment: Fragment,
	},

	#[error("Windowed view group window must not set pane")]
	WindowedViewGroupWindowHasPane {
		fragment: Fragment,
	},

	#[error("Windowed view group window must not set slots")]
	WindowedViewGroupWindowHasSlots {
		fragment: Fragment,
	},

	#[error("Windowed view group window must be tumbling or rolling")]
	WindowedViewGroupWindowKindUnsupported {
		fragment: Fragment,
	},

	#[error("Windowed view group window must be on the main chain")]
	WindowedViewGroupWindowNotOnMainChain {
		fragment: Fragment,
	},

	#[error("Windowed view group members must share everything but the window")]
	WindowedViewGroupMembersDiffer {
		member: String,
		fragment: Fragment,
	},

	#[error("Cannot mix keyed and ordinal rows in the same INSERT")]
	InsertMixedRowTypes {
		fragment: Fragment,
	},

	#[error("INSERT ... WITH is only supported for queues")]
	InsertWithOnlyForQueues {
		fragment: Fragment,
	},

	#[error("queue `{queue}` declares deduplicate by {{{by}}}; INSERT WITH deduplication_key is not allowed")]
	InsertWithKeyOnDeduplicatingQueue {
		fragment: Fragment,
		queue: String,
		by: String,
	},

	#[error("queue items are immutable")]
	QueueImmutable {
		fragment: Fragment,
	},

	#[error("view `{namespace}::{view}` is written only by its flow: {operation} is not allowed")]
	ViewNotWritable {
		namespace: String,
		view: String,
		operation: &'static str,
		fragment: Fragment,
	},

	#[error("Ordinal INSERT expects {expected} values, got {actual}")]
	InsertOrdinalWrongLength {
		fragment: Fragment,
		expected: usize,
		actual: usize,
		column_names: Vec<String>,
	},

	#[error("BREAK can only be used inside a loop")]
	BreakOutsideLoop,

	#[error("CONTINUE can only be used inside a loop")]
	ContinueOutsideLoop,

	#[error("Multiple statements must be separated by semicolons")]
	MissingSemicolon {
		fragment: Fragment,
		count: usize,
	},

	#[error("{operator} needs an input")]
	MissingInput {
		operator: &'static str,
		fragment: Fragment,
	},

	#[error("`{namespace}::{name}` is an enum, not an event")]
	EnumIsNotEvent {
		namespace: String,
		name: String,
		fragment: Fragment,
	},

	#[error("Internal error in function {name}: {details}")]
	InternalFunctionError {
		name: String,
		fragment: Fragment,
		details: String,
	},

	#[error("`{column}` is declared as the #time populator but the object has no such column")]
	TimePopulatorUnknownColumn {
		column: String,
		available: Vec<String>,
		fragment: Fragment,
	},

	#[error("`{column}` is declared as the #time populator but is {found}, not DateTime")]
	TimePopulatorNotDateTime {
		column: String,
		found: ValueType,
		fragment: Fragment,
	},

	#[error("event-time column `{column}` cannot use a dictionary")]
	TimePopulatorDictionary {
		column: String,
		fragment: Fragment,
	},
}

impl From<RqlError> for ValueError {
	fn from(err: RqlError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

#[derive(Debug, Clone)]
pub enum IdentifierError {
	SourceNotFound(ObjectNotFoundError),
	RemoteNamespace {
		namespace: String,
		name: String,
		address: String,
		fragment: Fragment,
	},
}

impl fmt::Display for IdentifierError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			IdentifierError::SourceNotFound(e) => {
				write!(f, "{}", e)
			}
			IdentifierError::RemoteNamespace {
				namespace,
				name,
				address,
				..
			} => {
				write!(
					f,
					"Remote namespace '{}': source '{}' is on remote instance at {}",
					namespace, name, address
				)
			}
		}
	}
}

impl error::Error for IdentifierError {}

impl From<IdentifierError> for ValueError {
	fn from(err: IdentifierError) -> Self {
		match err {
			IdentifierError::SourceNotFound(ref e) => CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: e.namespace.clone(),
				name: e.name.clone(),
				fragment: e.fragment.clone(),
			}
			.into(),
			IdentifierError::RemoteNamespace {
				namespace,
				name,
				address,
				fragment,
			} => {
				let notes = vec![
					format!("Namespace '{}' is configured as a remote namespace", namespace),
					format!("Remote gRPC address: {}", address),
				];
				ValueError(Box::new(Diagnostic {
					code: "REMOTE_001".to_string(),
					rql: None,
					message: format!(
						"Remote namespace '{}': source '{}' is on remote instance at {}",
						namespace, name, address
					),
					column: None,
					fragment,
					label: Some("source is on a remote instance".to_string()),
					help: Some(
						"Remote namespaces cannot be queried directly. Use the remote instance's endpoint instead."
							.to_string(),
					),
					notes,
					cause: None,
					operator_chain: None,
				}))
			}
		}
	}
}

#[derive(Debug, Clone)]
pub struct ObjectNotFoundError {
	pub namespace: String,
	pub name: String,
	pub fragment: Fragment,
}

impl fmt::Display for ObjectNotFoundError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if self.namespace == "public" || self.namespace.is_empty() {
			write!(f, "Table or view '{}' does not exist", self.name)
		} else {
			write!(f, "Table or view '{}::{}' does not exist", self.namespace, self.name)
		}
	}
}

#[cfg(test)]
pub mod tests;
