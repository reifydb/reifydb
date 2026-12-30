// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		layout::{LayoutColumn, RowLayout},
		pod::EncodedPodRow,
		view::{RowHeader, RowOverlayIndex, RowSlot},
	},
};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	actors::pending::PendingWrite,
	common::{OnEmpty, OperatorClass, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain},
	delta::RemoveVisibility,
	flow::parameter::{DeclaredParameter, ParameterKind},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::heap::{DropCounts, OperatorSample, StateMemory},
	operator_with::{ApplyWith, Windows, WithSpan},
	state::{
		batch::StateBatch,
		timer::{ScannedCell, TimerKind, TimerMove},
	},
};
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	util::cowvec::CowVec,
	value::{
		constraint::bytes::FieldBytes,
		datetime::DateTime,
		dictionary::DictionaryId,
		duration::Duration,
		sumtype::SumTypeId,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::flow::{operator::timer::Timer, port::sample::PortSample};

impl PortSample for OperatorId {
	fn samples() -> Vec<Self> {
		vec![OperatorId(1), OperatorId(u64::MAX)]
	}
}

impl PortSample for KeyspaceId {
	fn samples() -> Vec<Self> {
		vec![KeyspaceId::GUEST_ACCUMULATOR, KeyspaceId::EMIT]
	}
}

impl PortSample for KeyspaceMask {
	fn samples() -> Vec<Self> {
		vec![KeyspaceMask::default(), KeyspaceMask::windowed(), KeyspaceMask::all()]
	}
}

impl PortSample for GroupId {
	fn samples() -> Vec<Self> {
		let mut bytes = [0; GroupId::WIDTH];
		for (position, byte) in (1..).zip(&mut bytes) {
			*byte = position;
		}
		vec![GroupId::ROOT, GroupId::from_bytes(bytes)]
	}
}

impl PortSample for EncodedKey {
	fn samples() -> Vec<Self> {
		vec![EncodedKey::new([]), EncodedKey::new([1, 2]), EncodedKey::new([0xab; 200])]
	}
}

impl PortSample for GroupStateKey {
	fn samples() -> Vec<Self> {
		vec![
			GroupStateKey::new(GroupId::ROOT, KeyspaceId::GUEST_ACCUMULATOR, []),
			GroupStateKey::new(GroupId::UNKEYED, KeyspaceId::EMIT, [1, 0, 0xff]),
		]
	}
}

impl PortSample for EncodedPodRow {
	fn samples() -> Vec<Self> {
		vec![EncodedPodRow::new(&[]), EncodedPodRow::new(&[7, 0, 0xff, 0x80])]
	}
}

impl PortSample for StateBatch {
	fn samples() -> Vec<Self> {
		let remove = |announce| {
			Some(PendingWrite::Remove {
				announce,
			})
		};
		let ops = vec![
			None,
			Some(PendingWrite::Set(EncodedBytes(CowVec::new(vec![4, 5])))),
			remove(RemoveVisibility::Silent),
			remove(RemoveVisibility::Announced),
			remove(RemoveVisibility::Unobserved),
		];
		let keys = (0u8..).take(ops.len());
		let keys = keys.map(|key| GroupStateKey::new(GroupId::ROOT, KeyspaceId::EMIT, [key])).collect();
		let mut values = vec![None; ops.len()];
		values[1] = Some(EncodedPodRow::new(&[1, 2, 3]));
		vec![
			StateBatch::from_parts(Vec::new(), Vec::new(), Vec::new()).expect("an empty batch is valid"),
			StateBatch::from_parts(keys, values, ops).expect("every part has one entry per key"),
		]
	}
}

impl PortSample for ForgetPassOutcome {
	fn samples() -> Vec<Self> {
		vec![
			ForgetPassOutcome::NOTHING,
			ForgetPassOutcome {
				removed: Count::new(0x0102),
				more: true,
			},
		]
	}
}

impl PortSample for TimerKind {
	fn samples() -> Vec<Self> {
		vec![
			TimerKind::Seal,
			TimerKind::RowTtl,
			TimerKind::Tick,
			TimerKind::ForgetPass,
			TimerKind::SealSlice,
			TimerKind::CellClose,
		]
	}
}

impl PortSample for TimerMove {
	fn samples() -> Vec<Self> {
		let first = Some(DateTime::from_nanos(1));
		let second = Some(DateTime::from_nanos(2));
		let moves = [(None, None), (first, None), (None, second), (first, second)];
		moves.into_iter()
			.map(|(before, after)| TimerMove {
				key: EncodedKey::new([3, 4]),
				before,
				after,
			})
			.collect()
	}
}

impl PortSample for ScannedCell {
	fn samples() -> Vec<Self> {
		vec![
			ScannedCell {
				group: GroupId::ROOT,
				rows: Vec::new(),
			},
			ScannedCell {
				group: GroupId::UNKEYED,
				rows: PortSample::samples(),
			},
		]
	}
}

impl PortSample for Timer<'static> {
	fn samples() -> Vec<Self> {
		TimerKind::samples()
			.into_iter()
			.map(|kind| Timer {
				due: DateTime::from_nanos(5),
				kind,
				key: &[1, 2, 3],
			})
			.collect()
	}
}

impl PortSample for OperatorClass {
	fn samples() -> Vec<Self> {
		vec![OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed]
	}
}

impl PortSample for OperatorCapability {
	fn samples() -> Vec<Self> {
		let mut samples = OperatorCapability::ALL.to_vec();
		samples.reverse();
		samples
	}
}

impl PortSample for ParameterKind {
	fn samples() -> Vec<Self> {
		vec![
			ParameterKind::Text,
			ParameterKind::Bool,
			ParameterKind::Integer,
			ParameterKind::Number,
			ParameterKind::Duration,
			ParameterKind::Column,
			ParameterKind::List(&ParameterKind::Text),
			ParameterKind::List(&ParameterKind::Bool),
			ParameterKind::List(&ParameterKind::Integer),
			ParameterKind::List(&ParameterKind::Number),
			ParameterKind::List(&ParameterKind::Duration),
			ParameterKind::List(&ParameterKind::Column),
		]
	}
}

impl PortSample for DeclaredParameter {
	fn samples() -> Vec<Self> {
		vec![
			DeclaredParameter {
				name: "value".to_string(),
				kind: ParameterKind::Column,
				required: true,
				description: "the column that is read".to_string(),
			},
			DeclaredParameter {
				name: "targets".to_string(),
				kind: ParameterKind::List(&ParameterKind::Number),
				required: false,
				description: String::new(),
			},
		]
	}
}

impl PortSample for WindowRequirements {
	fn samples() -> Vec<Self> {
		vec![
			WindowRequirements {
				takes_window: false,
				kinds: &[],
				domain: WindowSizeDomain::Time,
				needs: WindowNeeds::NONE,
			},
			WindowRequirements {
				takes_window: true,
				kinds: &["tumbling", "rolling"],
				domain: WindowSizeDomain::Slots,
				needs: WindowNeeds::PANE.and(WindowNeeds::CLOSE),
			},
		]
	}
}

impl PortSample for OperatorSample {
	fn samples() -> Vec<Self> {
		vec![
			OperatorSample::default(),
			OperatorSample {
				memory: Some(StateMemory {
					entries: Count::new(1),
					bytes: ByteSize::from_bytes(2),
				}),
				row_number_cache: Some(StateMemory {
					entries: Count::new(3),
					bytes: ByteSize::from_bytes(4),
				}),
				drops: DropCounts {
					inserts_past_seal: Some(5),
					updates_past_seal: Some(6),
					removes_past_seal: Some(7),
					rows_in_sealed_windows: Some(8),
					changes_past_immutable: Some(9),
					refused_session_rows: Some(10),
					removes_of_forgotten_distinct: Some(11),
				},
			},
		]
	}
}

impl PortSample for ApplyWith {
	fn samples() -> Vec<Self> {
		let minute = Duration::from_micros_infallible(60_000_000);
		vec![
			ApplyWith::default(),
			ApplyWith {
				windows: Windows::Single(
					WindowKind::Rolling {
						size: WindowSize::Duration(minute),
						lag: None,
						pane: Some(minute),
						on_empty: OnEmpty::Remove,
					},
					Some(WithSpan::Duration(minute)),
				),
				drop: Some(WithSpan::Slots(3)),
				forget: Some(minute),
			},
		]
	}
}

impl PortSample for RowLayout {
	fn samples() -> Vec<Self> {
		let slots = [
			RowSlot::Base {
				base: 2,
				index: 0x0102,
			},
			RowSlot::Overlay(RowOverlayIndex::FIRST),
			RowSlot::Header {
				base: 1,
				value: RowHeader::Time,
			},
			RowSlot::Header {
				base: 0,
				value: RowHeader::Sequence,
			},
		];
		let mut columns: Vec<_> = (0..)
			.zip(slots)
			.map(|(position, slot)| LayoutColumn {
				name: format!("column{position}"),
				field_type: FieldType::optional_any(),
				slot,
			})
			.collect();
		columns[0].field_type = FieldType {
			value_type: ValueType::Utf8,
			optional: false,
			bytes_max: Some(FieldBytes::new(8)),
			dictionary_id: Some(DictionaryId(9)),
			sumtype: Some(SumTypeId(10)),
			none_only: true,
		};
		vec![RowLayout::empty(), RowLayout::new(columns)]
	}
}
