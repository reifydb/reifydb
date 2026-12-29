// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{IntoDiagnostic, TypeError, ValueError},
	fragment::Fragment,
	value::{
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub mod diagnostic;

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
	#[error(transparent)]
	Type(#[from] TypeError),

	#[error("variable-length types (UTF8, BLOB) are not supported in indexes")]
	IndexVariableLengthNotSupported,

	#[error("mismatch between number of types ({types_len}) and directions ({directions_len})")]
	IndexTypesDirectionsMismatch {
		types_len: usize,
		directions_len: usize,
	},

	#[error("Result set processing error: {message}")]
	ResultSetError {
		message: String,
	},

	#[error("cannot append rows: '{column}' is present on one side but not the other")]
	AppendSystemColumnMismatch {
		column: String,
	},

	#[error("operator setting '{key}' is a slot count ({count}), but this operator is measured in time")]
	OperatorWithSlotsSpan {
		key: &'static str,
		count: u64,
	},

	#[error("immutable {immutable} must be strictly less than drop {drop}")]
	OperatorWithImmutableNotBelowDrop {
		immutable: Duration,
		drop: Duration,
	},

	#[error("this operator needs 'window' in its with block")]
	OperatorWithWindowMissing,

	#[error("this operator needs 'pane' in its rolling window's with block")]
	OperatorWithPaneMissing,

	#[error("this operator needs 'drop' or 'immutable' in its with block, without one its windows never close")]
	OperatorWithWindowNeverCloses,

	#[error("{operator} cannot run a rolling window: its partials would grow with every sample")]
	OperatorRollingUnbounded {
		operator: &'static str,
	},

	#[error("{operator} cannot carry an emptied rolling window: it has no carried row")]
	OperatorRollingCarryUnsupported {
		operator: &'static str,
	},

	#[error("window '{kind}' is not supported by this operator, use '{supported}'")]
	OperatorWithWindowKindUnsupported {
		kind: &'static str,
		supported: String,
	},

	#[error("this operator takes no window, but window '{kind}' was given")]
	OperatorWithWindowNotSupported {
		kind: &'static str,
	},

	#[error("the window size is a slot count ({count}), but this operator windows by time")]
	OperatorWithWindowSizeSlots {
		count: u64,
	},

	#[error("the window size is a duration ({size}), but this operator counts slots")]
	OperatorWithWindowSizeDuration {
		size: Duration,
	},

	#[error("the window slide is a slot count ({count}), but this operator windows by time")]
	OperatorWithWindowSlideSlots {
		count: u64,
	},

	#[error("the window slide is a duration ({slide}), but this operator counts slots")]
	OperatorWithWindowSlideDuration {
		slide: Duration,
	},

	#[error("a session window needs a gap above zero")]
	OperatorWithSessionZeroGap,

	#[error("a session window splits and merges its sessions and takes no immutable span (immutable: {immutable})")]
	OperatorWithSessionImmutable {
		immutable: Duration,
	},

	#[error("operator setting '{key}' is a duration ({duration}), but this operator is measured in slots")]
	OperatorWithDurationSpan {
		key: &'static str,
		duration: Duration,
	},

	#[error("a nostate operator takes no 'with'")]
	OperatorWithNotAccepted,

	#[error("a managed operator needs 'forget'")]
	OperatorForgetRequired,

	#[error("this operator takes no 'forget'")]
	OperatorWithForgetNotSupported,

	#[error("forget {forget} must not be below drop {drop}")]
	OperatorWithForgetBelowDrop {
		forget: Duration,
		drop: Duration,
	},

	#[error("timer kind '{kind}' is reserved for the engine")]
	OperatorTimerKindReserved {
		kind: &'static str,
	},

	#[error("timer kind '{kind}' keeps one timer per key and cannot be rearmed in a batch")]
	OperatorTimerKindNotBatched {
		kind: &'static str,
	},

	#[error("cannot use column `{column}` in a primary key: a {ty} value cannot be a key")]
	PrimaryKeyDigestColumn {
		fragment: Fragment,
		column: String,
		ty: ValueType,
	},

	#[error("expected {expected}, got {actual}")]
	DigestWriteTypeMismatch {
		fragment: Fragment,
		expected: TypeSpec,
		actual: ValueType,
	},

	#[error("tag {tag} is not a variant: valid tags are {valid:?}")]
	SumTypeTagOutOfRange {
		fragment: Fragment,
		tag: u8,
		valid: Vec<u8>,
	},

	#[error("sequence generator of type `{value_type}` is exhausted")]
	SequenceExhausted {
		value_type: ValueType,
	},

	#[error("{subsystem} subsystem initialization failed: {reason}")]
	SubsystemInitFailed {
		subsystem: String,
		reason: String,
	},

	#[error("Required feature '{feature}' is not enabled")]
	SubsystemFeatureDisabled {
		feature: String,
	},

	#[error("Failed to bind to {addr}: {reason}")]
	SubsystemBindFailed {
		addr: String,
		reason: String,
	},

	#[error("Failed to get local address: {reason}")]
	SubsystemAddressUnavailable {
		reason: String,
	},
}

impl From<CoreError> for ValueError {
	fn from(err: CoreError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
