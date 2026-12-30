// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	sync::{Mutex, PoisonError},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, shape::RowShapeField, view::Row},
};
use reifydb_flow_window::{
	coord::{ByU8, SlotSpan},
	settings::WindowSettings,
	span::WindowSpan,
};
use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	key::operator::state::{KeyspaceId, OperatorStateKey},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
	state::timer::TimerKind,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		parameter::OperatorParameter,
		view::{ColumnsView, RowView},
		windowed::{
			operator::{CarryEmit, WindowedOperator},
			row::{Carry, RowDriver},
		},
	},
	row,
};
use reifydb_testing::{
	chaos::operator::event::Row as CoreRow,
	sdk::{
		builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
		in_process::harness::{ArmedTimer, InProcessOperatorHarness, builder::InProcessOperatorHarnessBuilder},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	factory::time::millis,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

use crate::sdk_suite::sdk::{
	members::{
		SIZES, STATES, VolumeAccumulator, carry::CarryProbe, group_with, input_fields, input_row, mounted,
		single_with, tumbling,
	},
	output_layout, read,
};

const FORGET_REFUSED: &str = "Error FLOW_080\n  this operator takes no 'forget'\n";
const DROP: u64 = 2_000;
const NODE: OperatorId = OperatorId(1);
const PAUSED: u64 = 60_000;
const HOUR_SEALED: u64 = 4_000_000;
const SEVEN_SIZES: [u64; 7] = [1_000, 5_000, 15_000, 60_000, 300_000, 900_000, 3_600_000];
const SEVEN_STATES: [OperatorId; 7] = [
	OperatorId(21),
	OperatorId(22),
	OperatorId(23),
	OperatorId(24),
	OperatorId(25),
	OperatorId(26),
	OperatorId(27),
];
const SLOT_SIZES: [u64; 2] = [10, 30];
const SLOT_DROP: u64 = 2;
const REFUSED_SLOTS: u64 = 7;

const TRADING: &Pinned = &[
	&[
		"diff 0 origin None post [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None post [ETH, 9223372036854775808, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None pre [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None pre [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None post [BTC, 9223372037854775808, 2, 17, true, 3, 1970-01-01T00:00:01.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None pre [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None pre [BTC, 9223372037854775808, 2, 17, true, 3, 1970-01-01T00:00:01.000000000Z] post [BTC, 9223372037854775808, 2, 18, true, 3, 1970-01-01T00:00:01.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None post [ETH, 9223372038854775808, 3, 5, true, 4, 1970-01-01T00:00:02.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None post [ETH, 9223372037854775808, 4, 5, true, 5, 1970-01-01T00:00:01.000000000Z]",
		"diff 1 origin None pre [ETH, 9223372038854775808, 3, 5, true, 4, 1970-01-01T00:00:02.000000000Z] post [ETH, 9223372038854775808, 3, 4, true, 4, 1970-01-01T00:00:02.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None pre [ETH, 9223372038854775808, 3, 4, true, 4, 1970-01-01T00:00:02.000000000Z] post [ETH, 9223372038854775808, 3, 5, true, 4, 1970-01-01T00:00:02.000000000Z]",
		"diff 1 origin None pre [ETH, 9223372037854775808, 4, 5, true, 5, 1970-01-01T00:00:01.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&[
		"diff 0 origin None post [ETH, 9223372037854775808, 6, 5, true, 6, 1970-01-01T00:00:01.000000000Z]",
		"diff 1 origin None pre [ETH, 9223372038854775808, 3, 5, true, 4, 1970-01-01T00:00:02.000000000Z] post [ETH, 9223372038854775808, 3, 6, true, 4, 1970-01-01T00:00:02.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key []",
	],
	&["seal timer due 1970-01-01T00:00:04.001000000Z key []"],
	&["output watermark 1970-01-01T00:00:00.000000000Z", "seal timer due 1970-01-01T00:00:04.001000000Z key []"],
	&[
		"diff 0 origin None post [BTC, 9223372039854775808, 1, 2, true, 7, 1970-01-01T00:00:03.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:04.001000000Z key []",
	],
	&[
		"diff 0 origin None post [ETH, 9223372039854775808, 1, 3, true, 8, 1970-01-01T00:00:03.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:04.001000000Z key []",
	],
	&["seal timer due 1970-01-01T00:00:05.001000000Z key []"],
	&[
		"diff 0 origin None post [BTC, 9223372040854775808, 2, 1, true, 9, 1970-01-01T00:00:04.000000000Z]",
		"diff 0 origin None post [ETH, 9223372040854775808, 2, 1, true, 10, 1970-01-01T00:00:04.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:05.001000000Z key []",
	],
];

const SLOTS: &Pinned = &[
	&[
		"diff 0 origin None post [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None post [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None post [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None post [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None post [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None pre [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 0, 6, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None pre [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 0, 6, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [ETH, 0, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 0, 6, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [ETH, 10, 1, 6, true, 3, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None post [BTC, 10, 2, 10, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None post [ETH, 10, 1, 6, true, 3, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None post [BTC, 10, 2, 10, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [ETH, 0, 6, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 0, 7, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None pre [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 12, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None pre [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 12, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None pre [BTC, 10, 2, 10, true, 4, 1970-01-01T00:00:00.000000000Z] post [BTC, 10, 2, 12, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None pre [BTC, 0, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 12, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None pre [BTC, 10, 2, 10, true, 4, 1970-01-01T00:00:00.000000000Z] post [BTC, 10, 2, 12, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 0, 12, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 14, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [ETH, 20, 1, 1, true, 5, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None post [BTC, 20, 3, 2, true, 6, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None post [ETH, 20, 1, 1, true, 5, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None post [BTC, 20, 3, 2, true, 6, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [ETH, 0, 7, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 0, 8, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None pre [BTC, 0, 14, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None pre [BTC, 20, 3, 2, true, 6, 1970-01-01T00:00:00.000000000Z] post [BTC, 20, 3, 12, true, 6, 1970-01-01T00:00:00.000000000Z]",
		"diff 1 origin None pre [BTC, 10, 2, 12, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None pre [BTC, 20, 3, 2, true, 6, 1970-01-01T00:00:00.000000000Z] post [BTC, 20, 3, 12, true, 6, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 1 origin None pre [BTC, 10, 2, 12, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 0, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 0, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [ETH, 30, 4, 1, true, 7, 1970-01-01T00:00:00.000000000Z]",
		"diff 0 origin None post [BTC, 30, 1, 3, true, 8, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
		"member 0 diff 0 origin None post [ETH, 30, 4, 1, true, 7, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None post [BTC, 30, 1, 3, true, 8, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [ETH, 30, 4, 8, true, 3, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None post [BTC, 30, 1, 15, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
	],
];

const GROUP: &Pinned = &[
	&[
		"member 0 diff 0 origin None post [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None post [ETH, 9223372037854775808, 5, 0, false, 2, 1970-01-01T00:00:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None post [ETH, 9223372036854775808, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None post [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 diff 0 origin None post [ETH, 9223372036854775808, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None pre [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 10, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None pre [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 15, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372037854775808, 2, 17, true, 3, 1970-01-01T00:00:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 19, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 19, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None pre [BTC, 9223372036854775808, 17, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 0 diff 0 origin None pre [BTC, 9223372037854775808, 2, 17, true, 3, 1970-01-01T00:00:01.000000000Z] post [BTC, 9223372037854775808, 2, 18, true, 3, 1970-01-01T00:00:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 19, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 20, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 19, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 20, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None pre [BTC, 9223372037854775808, 2, 18, true, 3, 1970-01-01T00:00:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 20, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 20, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372037854775808, 3, 18, true, 4, 1970-01-01T00:00:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 21, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 18, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 21, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372045854775808, 1, 3, true, 5, 1970-01-01T00:00:09.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 21, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 22, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 21, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 22, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:03.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"seal timer due 1970-01-01T00:00:12.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 22, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 121, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 22, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 121, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:12.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None pre [BTC, 9223372045854775808, 1, 3, true, 5, 1970-01-01T00:00:09.000000000Z] post [BTC, 9223372045854775808, 3, 3, true, 5, 1970-01-01T00:00:09.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 121, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 123, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 121, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 123, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:12.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372097854775808, 4, 3, true, 6, 1970-01-01T00:01:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [BTC, 9223372096854775808, 4, 123, true, 3, 1970-01-01T00:01:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 123, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 127, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:12.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372044854775808, 1, 3, true, 7, 1970-01-01T00:00:08.000000000Z]",
		"member 0 diff 1 origin None pre [BTC, 9223372045854775808, 3, 3, true, 5, 1970-01-01T00:00:09.000000000Z] post [BTC, 9223372045854775808, 3, 1, true, 5, 1970-01-01T00:00:09.000000000Z]",
		"member 0 diff 1 origin None pre [BTC, 9223372097854775808, 4, 3, true, 6, 1970-01-01T00:01:01.000000000Z] post [BTC, 9223372097854775808, 4, 3, true, 6, 1970-01-01T00:01:01.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None pre [BTC, 9223372036854775808, 123, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 124, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 1 diff 0 origin None pre [BTC, 9223372096854775808, 4, 123, true, 3, 1970-01-01T00:01:00.000000000Z] post [BTC, 9223372096854775808, 4, 124, true, 3, 1970-01-01T00:01:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 127, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 128, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:00:11.001000000Z key [0]",
		"seal timer due 1970-01-01T00:01:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&["seal timer due 1970-01-01T01:00:02.001000000Z key [2]"],
	&[
		"member 0 diff 0 origin None post [BTC, 9223372236854775808, 4, 4, true, 8, 1970-01-01T00:03:20.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [BTC, 9223372216854775808, 4, 4, true, 4, 1970-01-01T00:03:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [BTC, 9223372036854775808, 128, 0, false, 1, 1970-01-01T00:00:00.000000000Z] post [BTC, 9223372036854775808, 132, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:03:23.001000000Z key [0]",
		"seal timer due 1970-01-01T00:04:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
	&[
		"member 0 diff 0 origin None post [ETH, 9223372237854775808, 1, 5, true, 9, 1970-01-01T00:03:21.000000000Z]",
		"member 0 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 1 diff 0 origin None post [ETH, 9223372216854775808, 1, 5, true, 5, 1970-01-01T00:03:00.000000000Z]",
		"member 1 output watermark 1970-01-01T00:00:00.000000000Z",
		"member 2 diff 0 origin None pre [ETH, 9223372036854775808, 5, 0, false, 2, 1970-01-01T00:00:00.000000000Z] post [ETH, 9223372036854775808, 6, 0, false, 2, 1970-01-01T00:00:00.000000000Z]",
		"member 2 output watermark 1970-01-01T00:00:00.000000000Z",
		"seal timer due 1970-01-01T00:03:23.001000000Z key [0]",
		"seal timer due 1970-01-01T00:04:02.001000000Z key [1]",
		"seal timer due 1970-01-01T01:00:02.001000000Z key [2]",
	],
];

const NEVER_SEALING: &Pinned = &[
	&[
		"diff 0 origin None post [BTC, 0, 1, 0, false, 1, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [BTC, 10, 1, 1, true, 2, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [BTC, 20, 1, 1, true, 3, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [BTC, 30, 1, 1, true, 4, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [BTC, 50, 1, 1, true, 5, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
	&[
		"diff 0 origin None post [BTC, 40, 1, 1, true, 6, 1970-01-01T00:00:00.000000000Z]",
		"diff 1 origin None pre [BTC, 50, 1, 1, true, 5, 1970-01-01T00:00:00.000000000Z] post [BTC, 50, 1, 1, true, 5, 1970-01-01T00:00:00.000000000Z]",
		"output watermark 1970-01-01T00:00:00.000000000Z",
	],
];

const AFTER_PAUSE: &Pinned = &[&[
	"diff 0 origin None post [BTC, 9223372097854775808, 5, 7, true, 12, 1970-01-01T00:01:01.000000000Z]",
	"output watermark 1970-01-01T00:00:00.000000000Z",
]];

type New = InProcessOperatorHarness<RowDriver<CarryProbe, Carry>>;
type NewSlots = InProcessOperatorHarness<RowDriver<SlotCarry, Carry>>;
type Carried = Vec<(u64, f64, Option<f64>)>;
type Pinned = [&'static [&'static str]];

static WINDOW_CHECKS: Mutex<BTreeMap<u64, usize>> = Mutex::new(BTreeMap::new());

enum Step {
	Apply(Change),
	Watermark(u64),
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct SlotOut {
	group: String,
	window_start: u64,
	volume: f64,
	carry_in: f64,
	has_carry: bool,
}

row!(SlotOut {
	group: String,
	window_start: u64,
	volume: f64,
	carry_in: f64,
	has_carry: bool
});

struct SlotCarry {
	node: OperatorId,
}

impl OperatorMetadata for SlotCarry {
	const NAME: &'static str = "slot_carry_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = <CarryProbe as OperatorMetadata>::OUTPUT_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SlotCarry {
	type Coord = ByU8;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = SlotOut;

	fn create(operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self {
			node: operator_id,
		})
	}

	fn check_window(&self, settings: &WindowSettings<ByU8>) -> Result<(), SdkError> {
		*WINDOW_CHECKS.lock().unwrap_or_else(PoisonError::into_inner).entry(self.node.0).or_default() += 1;
		match settings.fixed_size() == SlotSpan::of(REFUSED_SLOTS) {
			true => {
				Err(SdkError::OperatorError("slot_carry_probe refuses a seven slot window".to_string()))
			}
			false => Ok(()),
		}
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByU8>>, SdkError> {
		rows.iter()
			.map(|&i| match cols.row(i) {
				Some(row) => Ok(row.u64("slot")?.map(ByU8)),
				None => Ok(None),
			})
			.collect()
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				let Some(row) = cols.row(i) else {
					return Ok(None);
				};
				let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?) else {
					return Ok(None);
				};
				Ok(Some((group.to_string(), size)))
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByU8>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl CarryEmit for SlotCarry {
	type Carry = f64;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByU8>,
		value: &f64,
		prev: Option<&f64>,
	) -> Option<SlotOut> {
		Some(SlotOut {
			group: group.clone(),
			window_start: span.start.0,
			volume: *value,
			carry_in: prev.copied().unwrap_or(0.0),
			has_carry: prev.is_some(),
		})
	}

	fn carry_forward(&self, value: &f64, _prev: Option<&f64>) -> Option<f64> {
		Some(*value)
	}
}

fn new(with: ApplyWith) -> New {
	mounted(NODE.0, with, input_fields()).expect("the row driver mounts with the carry stage")
}

fn counted(with: ApplyWith) -> New {
	InProcessOperatorHarnessBuilder::<RowDriver<CarryProbe, Carry>>::new()
		.with_node_id(NODE)
		.with_input_layout(operator_layout(input_fields()).expect("the layout builds"))
		.with(with)
		.counting()
		.build()
		.expect("the row driver mounts with the carry stage")
}

fn seven_with() -> ApplyWith {
	let members = SEVEN_SIZES
		.into_iter()
		.zip(SEVEN_STATES)
		.map(|(size, state)| MemberWith {
			state,
			window: tumbling(size),
			immutable: None,
		})
		.collect();
	ApplyWith {
		windows: Windows::Members(members),
		drop: Some(WithSpan::Duration(millis(DROP))),
		forget: None,
	}
}

fn slot_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::of("group", ValueType::Utf8),
		RowShapeField::of("size", ValueType::Float64),
		RowShapeField::of("slot", ValueType::Uint64),
	]
}

fn slot_row(rn: u64, group: &str, slot: u64, size: f64) -> CoreRow {
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::float64(size), Value::Uint64(slot)])
		.with_fields(slot_fields())
		.build()
}

fn slots(count: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Slots(count),
	}
}

fn slot_with(windows: Windows) -> ApplyWith {
	ApplyWith {
		windows,
		drop: Some(WithSpan::Slots(SLOT_DROP)),
		forget: None,
	}
}

fn slot_members() -> Windows {
	Windows::Members(
		SLOT_SIZES
			.into_iter()
			.zip(STATES)
			.map(|(size, state)| MemberWith {
				state,
				window: slots(size),
				immutable: None,
			})
			.collect(),
	)
}

fn at(ms: u64) -> DateTime {
	DateTime::from_millis(ms as i64)
}

fn insert(rn: u64, group: &str, at_ms: u64, size: f64) -> Change {
	TestChangeBuilder::new().insert(input_row(rn, group, at_ms, size)).build()
}

fn seal_timers(timers: Vec<ArmedTimer>) -> Vec<ArmedTimer> {
	timers.into_iter().filter(|timer| timer.kind == TimerKind::Seal).collect()
}

fn held<D>(harness: &InProcessOperatorHarness<D>, keyspace: KeyspaceId) -> usize
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	harness.snapshot_state()
		.keys()
		.filter(|key| OperatorStateKey::decode(key).is_some_and(|decoded| decoded.keyspace == keyspace))
		.count()
}

fn carried(layout: &RowLayout, change: &Change) -> Carried {
	change.diffs
		.iter()
		.filter_map(|diff| diff.post().map(|rows| (diff, rows)))
		.flat_map(|(diff, rows)| {
			(0..diff.row_count()).map(move |row| {
				let carry = read::<bool>((layout, rows, row), "has_carry")
					.expect("has_carry")
					.then(|| read::<f64>((layout, rows, row), "carry_in").expect("carry_in"));
				(
					read::<u64>((layout, rows, row), "window_start").expect("window_start"),
					read::<f64>((layout, rows, row), "volume").expect("volume"),
					carry,
				)
			})
		})
		.collect()
}

fn trading_steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 0, 10.0)).insert(input_row(2, "ETH", 500, 5.0)).build(),
		),
		Step::Apply(insert(3, "BTC", 500, 5.0)),
		Step::Apply(change().update(input_row(3, "BTC", 500, 5.0), input_row(3, "BTC", 500, 7.0)).build()),
		Step::Apply(insert(4, "BTC", 1_200, 2.0)),
		Step::Apply(insert(5, "BTC", 700, 1.0)),
		Step::Apply(insert(6, "ETH", 2_100, 3.0)),
		Step::Apply(insert(7, "ETH", 1_300, 4.0)),
		Step::Apply(change().remove(input_row(7, "ETH", 1_300, 4.0)).build()),
		Step::Apply(insert(8, "ETH", 1_400, 6.0)),
		Step::Watermark(3_100),
		Step::Apply(insert(9, "BTC", 200, 99.0)),
		Step::Apply(insert(10, "BTC", 3_200, 1.0)),
		Step::Apply(insert(11, "ETH", 3_300, 1.0)),
		Step::Watermark(4_500),
		Step::Apply(
			change().insert(input_row(12, "BTC", 4_600, 2.0))
				.insert(input_row(13, "ETH", 4_700, 2.0))
				.build(),
		),
	]
}

fn group_steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 0, 10.0)).insert(input_row(2, "ETH", 1_500, 5.0)).build(),
		),
		Step::Apply(insert(3, "BTC", 500, 5.0)),
		Step::Apply(change().update(input_row(3, "BTC", 500, 5.0), input_row(3, "BTC", 500, 7.0)).build()),
		Step::Apply(insert(4, "BTC", 1_200, 2.0)),
		Step::Apply(insert(5, "BTC", 700, 1.0)),
		Step::Apply(change().remove(input_row(4, "BTC", 1_200, 2.0)).build()),
		Step::Apply(insert(6, "BTC", 1_300, 3.0)),
		Step::Apply(insert(7, "BTC", 9_000, 1.0)),
		Step::Watermark(9_000),
		Step::Apply(insert(8, "BTC", 200, 99.0)),
		Step::Apply(insert(9, "BTC", 9_500, 2.0)),
		Step::Apply(insert(10, "BTC", 61_000, 4.0)),
		Step::Apply(insert(11, "BTC", 8_100, 1.0)),
		Step::Watermark(200_000),
		Step::Apply(insert(12, "BTC", 200_500, 4.0)),
		Step::Apply(insert(13, "ETH", 201_000, 1.0)),
	]
}

fn row_line(row: &Row) -> String {
	assert!(row.bases().is_empty(), "an emitted window row must hold every value in its overlay");
	format!("[{}]", row.overlay().iter().map(ToString::to_string).collect::<Vec<_>>().join(", "))
}

fn lines(change: &Change) -> Vec<String> {
	let mut lines: Vec<String> = Vec::new();
	for (index, diff) in change.diffs.iter().enumerate() {
		for row in 0..diff.row_count() {
			let sides: Vec<String> = [("pre", diff.pre()), ("post", diff.post())]
				.into_iter()
				.filter_map(|(side, rows)| rows.map(|rows| format!("{side} {}", row_line(&rows[row]))))
				.collect();
			lines.push(format!("diff {index} origin {:?} {}", diff.origin(), sides.join(" ")));
		}
	}
	lines.push(format!("output watermark {}", change.changed_at));
	lines
}

fn member_lines(members: &[Change]) -> Vec<String> {
	members.iter()
		.enumerate()
		.flat_map(|(member, change)| {
			lines(change).into_iter().map(move |line| format!("member {member} {line}"))
		})
		.collect()
}

fn seal_timer_lines<D>(harness: &mut InProcessOperatorHarness<D>) -> Vec<String>
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	seal_timers(harness.armed_timers())
		.into_iter()
		.map(|timer| format!("seal timer due {} key {:?}", timer.due, timer.key))
		.collect()
}

fn assert_pinned(run: &str, observed: &[Vec<String>], pinned: &Pinned) {
	assert_eq!(observed.len(), pinned.len(), "{run}: the number of steps differs");
	for (index, (observed, pinned)) in observed.iter().zip(pinned).enumerate() {
		assert_eq!(
			observed, pinned,
			"{run}, step {index}: rows, row numbers, first times, watermark or seal timers differ"
		);
	}
}

fn run_single(new: &mut New, steps: Vec<Step>) -> (Vec<Vec<String>>, usize) {
	let mut observed = Vec::new();
	let mut compared = 0;
	for step in steps {
		let mut seen = match step {
			Step::Apply(change) => {
				let fresh = new.apply(change).expect("the row driver applies");
				compared += fresh.diffs.len();
				lines(&fresh)
			}
			Step::Watermark(ms) => {
				new.advance_flow_watermark(at(ms)).expect("the row driver's timers fire");
				Vec::new()
			}
		};
		seen.extend(seal_timer_lines(new));
		observed.push(seen);
	}
	(observed, compared)
}

fn run_group(new: &mut New, steps: Vec<Step>) -> (Vec<Vec<String>>, usize) {
	let mut observed = Vec::new();
	let mut compared = 0;
	for step in steps {
		let mut seen = match step {
			Step::Apply(change) => {
				let fresh = new.apply_members(change).expect("the row driver applies");
				compared += fresh.iter().map(|member| member.diffs.len()).sum::<usize>();
				member_lines(&fresh)
			}
			Step::Watermark(ms) => {
				new.advance_flow_watermark(at(ms)).expect("the row driver's timers fire");
				Vec::new()
			}
		};
		seen.extend(seal_timer_lines(new));
		observed.push(seen);
	}
	(observed, compared)
}

fn state_calls(driver: &New) -> BTreeMap<&'static str, usize> {
	let mut calls: BTreeMap<&'static str, usize> = BTreeMap::new();
	for (name, count) in driver.calls() {
		if name.starts_with("state_") || *name == "group_sweep" {
			*calls.entry(name).or_default() += count;
		}
	}
	calls
}

fn changed(
	before: &HashMap<EncodedKey, EncodedBytes>,
	after: &HashMap<EncodedKey, EncodedBytes>,
) -> Vec<(u64, KeyspaceId)> {
	let mut keys: Vec<(u64, KeyspaceId)> = after
		.iter()
		.filter(|(key, value)| before.get(*key) != Some(*value))
		.map(|(key, _)| key)
		.chain(before.keys().filter(|key| !after.contains_key(*key)))
		.map(|key| {
			let decoded = OperatorStateKey::decode(key).expect("a state key decodes");
			(decoded.operator.0, decoded.keyspace)
		})
		.collect();
	keys.sort_by_key(|(operator, keyspace)| (*operator, keyspace.0));
	keys
}

fn create_outcome<D>(with: &ApplyWith, fields: Vec<RowShapeField>) -> Result<(), String>
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	mounted::<D>(NODE.0, with.clone(), fields).map(|_| ()).map_err(|err| err.to_string())
}

fn refused(reason: &str) -> Result<(), String> {
	Err(ValueError::from(SdkError::OperatorError(reason.to_string())).to_string())
}

fn window_checks() -> usize {
	WINDOW_CHECKS.lock().unwrap_or_else(PoisonError::into_inner).values().sum()
}

#[test]
fn a_single_carry_view_on_the_row_driver_emits_what_the_old_carry_driver_emits_while_its_pairs_keep_trading() {
	// Fails when the row driver publishes a row, row number, first time, watermark or seal timer the old one does
	// not.
	let mut new = new(single_with(SIZES[0], DROP));

	let (observed, compared) = run_single(&mut new, trading_steps());

	assert_pinned("trading", &observed, TRADING);
	assert_eq!(
		compared, 15,
		"the steps must reach open, update, rollover, late row, late open, remove, reopen and seal"
	);
	assert!(
		new.armed_timers().iter().any(|timer| timer.kind == TimerKind::Tick),
		"a sealed carry window must queue a forget pass, the shared seal path arms it"
	);
}

#[test]
fn a_pair_paused_past_window_and_drop_starts_fresh_whether_the_seal_timer_or_the_trade_runs_first() {
	// Fails when the timer path and the trade path disagree: a carry would depend on which ran first.
	let layout = output_layout(&new(single_with(SIZES[0], DROP)));
	let after_pause = |timer_first: bool| {
		let mut new = new(single_with(SIZES[0], DROP));
		let (observed, _) = run_single(&mut new, trading_steps());
		assert_pinned("trading", &observed, TRADING);
		match timer_first {
			true => {
				new.advance_flow_watermark(at(PAUSED)).expect("the row driver's timers fire");
				assert_eq!(
					held(&new, KeyspaceId::GUEST_WINDOW_CELL),
					0,
					"the timer deletes a sealed cell"
				);
			}
			false => new.set_flow_watermark(at(PAUSED)),
		}
		let trades = [insert(20, "BTC", PAUSED + 100, 3.0), insert(21, "BTC", PAUSED + 200, 4.0)];
		let fresh: Vec<Change> =
			trades.iter().map(|trade| new.apply(trade.clone()).expect("the row driver applies")).collect();
		new.advance_flow_watermark(at(PAUSED)).expect("the row driver's timers fire");
		let next = new.apply(insert(22, "BTC", PAUSED + 1_100, 5.0)).expect("the row driver applies");
		assert_pinned("after the pause", &[lines(&next)], AFTER_PAUSE);
		(fresh, next)
	};

	let (timer_first, timer_next) = after_pause(true);
	let (trade_first, trade_next) = after_pause(false);

	assert_eq!(
		carried(&layout, &timer_first[0]),
		[(DateTime::from_millis(PAUSED as i64).to_order(), 3.0, None)],
		"a pair paused past its window and drop must start with no carry"
	);
	let diffs = |changes: &[Change]| changes.iter().map(|change| change.diffs.clone()).collect::<Vec<_>>();
	assert_eq!(diffs(&timer_first), diffs(&trade_first), "the two orders must publish the same rows");
	assert_eq!(timer_next.diffs, trade_next.diffs);
}

#[test]
fn a_carry_group_on_the_row_driver_gives_each_member_what_the_old_driver_gives_a_group_and_a_single_view() {
	// Fails when members share a header or a section: one member carries or numbers another member's window.
	let layout = output_layout(&new(group_with(DROP)));
	let after_steps = |timer_first: bool| {
		let mut new = new(group_with(DROP));
		let (observed, compared) = run_group(&mut new, group_steps());
		assert_pinned("group", &observed, GROUP);
		assert_eq!(compared, 42, "the steps must reach every case for every member");
		match timer_first {
			true => {
				new.advance_flow_watermark(at(HOUR_SEALED)).expect("the row driver's timers fire");
				assert_eq!(
					held(&new, KeyspaceId::GUEST_WINDOW_CELL),
					0,
					"the timer deletes a sealed cell"
				);
			}
			false => new.set_flow_watermark(at(HOUR_SEALED)),
		}
		new.apply_members(insert(30, "BTC", HOUR_SEALED + 100, 6.0)).expect("the row driver applies")
	};

	let timer_first = after_steps(true);
	let trade_first = after_steps(false);

	for (member, fresh) in timer_first.iter().enumerate() {
		assert_eq!(carried(&layout, fresh)[0].2, None, "member {member} must start fresh after the pause");
	}
	let diffs = |changes: &[Change]| changes.iter().map(|change| change.diffs.clone()).collect::<Vec<_>>();
	assert_eq!(diffs(&timer_first), diffs(&trade_first), "the two orders must publish the same rows");
}

#[test]
fn a_short_member_keeps_its_carry_over_its_own_pause_while_the_longest_window_is_open() {
	// Fails when a header is dropped per member: the second member restarts though the hour window lives.
	let mut new = new(group_with(DROP));
	let layout = output_layout(&new);
	new.apply_members(insert(1, "BTC", 0, 10.0)).expect("the row driver applies");
	new.advance_flow_watermark(at(200_000)).expect("the timers fire");

	let resumed = new.apply_members(insert(2, "BTC", 200_500, 4.0)).expect("the row driver applies");

	assert_eq!(carried(&layout, &resumed[0])[0].2, Some(10.0), "the second member carries its sealed close");
	assert_eq!(carried(&layout, &resumed[1])[0].2, Some(10.0), "the minute member carries its sealed close");
	assert_eq!(carried(&layout, &resumed[2])[0].2, None, "the hour member is still in its first window");
}

#[test]
fn a_trade_into_the_newest_window_reads_and_writes_one_cell_and_no_plain_or_meta_row() {
	// Fails when a carry trade reads the window before it, or still writes a row per window or a meta row.
	for (members, with) in [(1, single_with(SIZES[0], DROP)), (7, seven_with())] {
		let mut driver = counted(with);
		let go = |driver: &mut New, change: Change| match members {
			1 => drop(driver.apply(change).expect("the single view applies")),
			_ => drop(driver.apply_members(change).expect("the group applies")),
		};
		for (rn, ms) in [0, 1_100, 2_200, 3_300].into_iter().enumerate() {
			go(&mut driver, insert(rn as u64 + 1, "BTC", ms, 1.0));
		}
		assert!(
			held(&driver, KeyspaceId::GUEST_ACCUMULATOR) >= 3,
			"precondition: older windows are plain rows"
		);
		driver.clear_calls();
		let before = driver.snapshot_state();

		go(&mut driver, insert(9, "BTC", 3_400, 1.0));

		assert_eq!(
			changed(&before, &driver.snapshot_state()),
			[(NODE.0, KeyspaceId::GUEST_WINDOW_CELL)],
			"{members} members: the pair's cell must be the only row written"
		);
		assert_eq!(
			state_calls(&driver),
			BTreeMap::from([("state_get", 1 + members), ("state_set", 1)]),
			"{members} members: one cell read per member and one cell write, the seal ledger answered from memory"
		);
	}
}

#[test]
fn the_row_driver_keeps_its_carry_state_in_the_cell() {
	// Fails when the carry state of a pair never reaches its cell row.
	let mut single = new(single_with(SIZES[0], DROP));
	let (observed, _) = run_single(&mut single, trading_steps());
	assert_pinned("trading", &observed, TRADING);
	let mut group = new(group_with(DROP));
	let (observed, _) = run_group(&mut group, group_steps());
	assert_pinned("group", &observed, GROUP);

	for new in [single, group] {
		assert!(held(&new, KeyspaceId::GUEST_WINDOW_CELL) > 0, "the carry state lives in the cell");
	}
}

#[test]
fn a_remounted_row_driver_reads_its_carry_state_back_and_continues_as_an_uninterrupted_run() {
	// Fails when carry state is kept only in memory: a restart loses a carry, a row number or a listed window.
	let layout = || operator_layout(input_fields()).expect("the layout builds");
	let mut steady = new(single_with(SIZES[0], DROP));
	let mut restarted = new(single_with(SIZES[0], DROP));
	let mut compared = 0;
	for (index, step) in trading_steps().into_iter().enumerate() {
		restarted.remount_with_input_layout(layout()).expect("the row driver remounts");
		match step {
			Step::Apply(change) => {
				let expected = steady.apply(change.clone()).expect("the steady driver applies");
				let resumed = restarted.apply(change).expect("the remounted driver applies");
				assert_eq!(resumed.diffs, expected.diffs, "step {index}");
				compared += expected.diffs.len();
			}
			Step::Watermark(ms) => {
				let expected = steady.advance_flow_watermark(at(ms)).expect("the timers fire");
				assert_eq!(
					restarted.advance_flow_watermark(at(ms)).expect("the timers fire"),
					expected
				);
			}
		}
		assert_eq!(
			restarted.snapshot_state(),
			steady.snapshot_state(),
			"step {index}: the stored state differs"
		);
	}
	assert_eq!(compared, 15);

	let mut steady = new(group_with(DROP));
	let mut restarted = new(group_with(DROP));
	for (index, step) in group_steps().into_iter().enumerate() {
		restarted.remount_with_input_layout(layout()).expect("the row driver remounts");
		match step {
			Step::Apply(change) => {
				let expected = steady.apply_members(change.clone()).expect("the steady driver applies");
				let resumed = restarted.apply_members(change).expect("the remounted driver applies");
				for (member, (resumed, expected)) in resumed.iter().zip(&expected).enumerate() {
					assert_eq!(resumed.diffs, expected.diffs, "step {index}, member {member}");
				}
			}
			Step::Watermark(ms) => {
				let expected = steady.advance_flow_watermark(at(ms)).expect("the timers fire");
				assert_eq!(
					restarted.advance_flow_watermark(at(ms)).expect("the timers fire"),
					expected
				);
			}
		}
	}
	assert_eq!(restarted.snapshot_state(), steady.snapshot_state(), "the stored group state differs");
}

#[test]
fn the_row_driver_refuses_at_create_what_the_old_carry_driver_refuses_with_the_same_text() {
	// Fails when a create rule is dropped, added or reordered: a declaration is accepted or refused differently.
	let time = |windows: Windows, drop: Option<WithSpan>, forget: Option<u64>| ApplyWith {
		windows,
		drop,
		forget: forget.map(millis),
	};
	let rolling = WindowKind::Rolling {
		size: WindowSize::Duration(millis(3_000)),
		lag: None,
		pane: None,
		on_empty: OnEmpty::Remove,
	};
	let sliding = WindowKind::Sliding {
		size: WindowSize::Duration(millis(4_000)),
		slide: WindowSize::Duration(millis(1_000)),
	};
	let session = WindowKind::Session {
		gap: millis(1_000),
	};
	let member = |window: WindowKind| MemberWith {
		state: STATES[0],
		window,
		immutable: None,
	};
	let drop = Some(WithSpan::Duration(millis(DROP)));
	let unsupported = |kind: &str| {
		format!(
			"Error FLOW_066\n  window '{kind}' is not supported by this operator, use 'tumbling'\n\nHELP\n  Change \
			 the window kind in the apply's with block.\n\n"
		)
	};
	let time_cases: Vec<(&str, ApplyWith, Result<(), String>)> = vec![
		(
			"no window",
			ApplyWith::default(),
			Err("Error FLOW_065\n  this operator needs 'window' in its with block\n\nHELP\n  Add a window to the \
			     apply, for example with { window: tumbling, duration: 1m }.\n\n"
				.to_string()),
		),
		("rolling", time(Windows::Single(rolling.clone(), None), drop.clone(), None), Err(unsupported("rolling"))),
		("sliding", time(Windows::Single(sliding.clone(), None), drop.clone(), None), Err(unsupported("sliding"))),
		("session", time(Windows::Single(session, None), drop.clone(), None), Err(unsupported("session"))),
		(
			"slot size on a time window",
			time(Windows::Single(slots(10), None), None, None),
			Err("Error FLOW_068\n  the window size is a slot count (10), but this operator windows by \
			     time\n\nHELP\n  Declare the size as a duration, for example duration: 1m.\n\n"
				.to_string()),
		),
		(
			"slot drop on a time window",
			time(Windows::Single(tumbling(1_000), None), Some(WithSpan::Slots(2)), None),
			Err("Error FLOW_063\n  operator setting 'drop' is a slot count (2), but this operator is measured in \
			     time\n\nHELP\n  Declare the setting as a duration, for example 30s, or use an operator measured \
			     in slots.\n\n"
				.to_string()),
		),
		("no drop", time(Windows::Single(tumbling(1_000), None), None, None), Ok(())),
		(
			"empty member list",
			time(Windows::Members(Vec::new()), drop.clone(), None),
			refused("member_carry_probe: a member list holds no member, a member list takes at least one \
			     tumbling window"),
		),
		(
			"sliding member",
			time(Windows::Members(vec![member(sliding)]), drop.clone(), None),
			refused("member_carry_probe: member 0 holds a sliding window, a member list takes tumbling windows \
			     only"),
		),
		("group", group_with(DROP), Ok(())),
	];
	for (case, with, pinned) in time_cases {
		let new = create_outcome::<RowDriver<CarryProbe, Carry>>(&with, input_fields());
		assert_eq!(new, pinned, "{case}");
	}
	let forget_cases: Vec<(&str, ApplyWith)> = vec![
		("forget", time(Windows::Single(tumbling(1_000), None), drop.clone(), Some(3_600_000))),
		("forget below drop", time(Windows::Single(tumbling(1_000), None), drop.clone(), Some(1_000))),
		("forget on the wrong kind", time(Windows::Single(rolling, None), drop.clone(), Some(1_000))),
		("group with a forget", time(group_with(DROP).windows, drop, Some(3_600_000))),
	];
	for (case, with) in forget_cases {
		let new = create_outcome::<RowDriver<CarryProbe, Carry>>(&with, input_fields());
		assert!(
			new.as_ref().is_err_and(|text| text.contains(FORGET_REFUSED)),
			"{case}: a carry apply must refuse forget like every windowed apply, got {new:?}"
		);
	}

	let slot = |windows: Windows, drop: Option<u64>, forget: Option<u64>| ApplyWith {
		windows,
		drop: drop.map(WithSpan::Slots),
		forget: forget.map(millis),
	};
	let slot_member = |state: OperatorId, size: u64| MemberWith {
		state,
		window: slots(size),
		immutable: None,
	};
	let refused_slots = || refused("slot_carry_probe refuses a seven slot window");
	let slot_cases: Vec<(&str, ApplyWith, Result<(), String>, usize)> = vec![
		("slot window", slot(Windows::Single(slots(10), None), Some(2), None), Ok(()), 1),
		(
			"nothing closes it",
			slot(Windows::Single(slots(10), None), None, None),
			Err("Error FLOW_101\n  this operator needs 'drop' or 'immutable' in its with block, without one its \
			     windows never close\n\nHELP\n  Add drop or immutable to the apply so that old windows close and \
			     their state is freed.\n\n"
				.to_string()),
			1,
		),
		("immutable only", slot(Windows::Single(slots(10), Some(WithSpan::Slots(3))), None, None), Ok(()), 1),
		(
			"slot forget",
			slot(Windows::Single(slots(10), None), Some(2), Some(60_000)),
			Err("Error FLOW_080\n  this operator takes no 'forget'\n\nHELP\n  Only managed operators free state \
			     by forget; every other operator refuses it. Remove forget from the with block.\n\n"
				.to_string()),
			0,
		),
		(
			"time size on a slot window",
			slot(Windows::Single(tumbling(1_000), None), Some(2), None),
			Err("Error FLOW_069\n  the window size is a duration (1s), but this operator counts \
			     slots\n\nHELP\n  Declare the size as a slot count, for example slots: 1.\n\n"
				.to_string()),
			0,
		),
		(
			"refused by the operator",
			slot(Windows::Single(slots(REFUSED_SLOTS), None), Some(2), None),
			refused_slots(),
			1,
		),
		("slot group", slot_with(slot_members()), Ok(()), 2),
		(
			"second member refused by the operator",
			slot(
				Windows::Members(vec![
					slot_member(STATES[0], 10),
					slot_member(STATES[1], REFUSED_SLOTS),
				]),
				Some(2),
				None,
			),
			refused_slots(),
			2,
		),
	];
	for (case, with, pinned, checks) in slot_cases {
		let before = window_checks();
		let new = create_outcome::<RowDriver<SlotCarry, Carry>>(&with, slot_fields());
		assert_eq!(new, pinned, "{case}");
		assert_eq!(window_checks() - before, checks, "{case}: check_window calls");
	}
	let tumbling_only = |domain: WindowSizeDomain| WindowRequirements {
		takes_window: true,
		kinds: &["tumbling"],
		domain,
		needs: WindowNeeds::CLOSE,
	};
	assert_eq!(<RowDriver<CarryProbe, Carry> as MountedOperator>::WINDOW, tumbling_only(WindowSizeDomain::Time));
	assert_eq!(<RowDriver<SlotCarry, Carry> as MountedOperator>::WINDOW, tumbling_only(WindowSizeDomain::Slots));
}

#[test]
fn a_sealed_backlog_of_carry_pairs_is_sealed_by_its_timers_and_leaves_no_state_behind() {
	// Fails when the carry stage skips the shared seal and forget path: sealed pairs keep their rows for ever.
	let mut driver = new(single_with(SIZES[0], DROP));
	for pair in 0..300u64 {
		driver.apply(insert(pair + 1, &format!("G{pair}"), 0, 1.0)).expect("the row driver applies");
		driver.apply(insert(pair + 301, &format!("G{pair}"), 1_100, 1.0)).expect("the row driver applies");
	}
	assert_eq!(held(&driver, KeyspaceId::GUEST_WINDOW_CELL), 300, "precondition: one cell per pair");
	assert_eq!(held(&driver, KeyspaceId::GUEST_ACCUMULATOR), 300, "precondition: one older plain row per pair");
	assert_eq!(
		driver.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL),
		600,
		"precondition: one due row per window"
	);

	let fired = driver.advance_flow_watermark(at(3_600_000)).expect("the timers fire");

	assert!(fired >= 2, "the seal timer and the forget pass must both run");
	for keyspace in [KeyspaceId::GUEST_WINDOW_CELL, KeyspaceId::GUEST_ACCUMULATOR] {
		assert_eq!(held(&driver, keyspace), 0, "sealed pairs must leave no row in {keyspace:?}");
	}
	assert_eq!(
		driver.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL),
		0,
		"sealed pairs must leave no seal entry"
	);
}

#[test]
fn slot_carry_views_on_the_row_driver_emit_what_the_old_driver_emits_and_start_fresh_after_a_pause() {
	// Fails when a store with no timers seals late: thresholds of one batch decide the carry of the next.
	let change = TestChangeBuilder::new;
	let batches = vec![
		change().insert(slot_row(1, "BTC", 3, 10.0)).insert(slot_row(2, "ETH", 4, 5.0)).build(),
		change().update(slot_row(2, "ETH", 4, 5.0), slot_row(2, "ETH", 4, 6.0)).build(),
		change().insert(slot_row(3, "ETH", 12, 1.0)).insert(slot_row(4, "BTC", 11, 2.0)).build(),
		change().insert(slot_row(5, "BTC", 5, 2.0)).build(),
		change().insert(slot_row(6, "ETH", 21, 1.0)).insert(slot_row(7, "BTC", 22, 3.0)).build(),
		change().remove(slot_row(4, "BTC", 11, 2.0)).build(),
		change().insert(slot_row(8, "ETH", 33, 4.0)).insert(slot_row(9, "BTC", 34, 1.0)).build(),
	];
	let mut new_single: NewSlots = mounted(NODE.0, slot_with(Windows::Single(slots(10), None)), slot_fields())
		.expect("the row driver mounts");
	let mut new_group: NewSlots =
		mounted(NODE.0, slot_with(slot_members()), slot_fields()).expect("the group mounts");
	let layout = output_layout(&new_single);
	let mut observed = Vec::new();
	let mut compared = 0;
	for batch in batches {
		let fresh = new_single.apply(batch.clone()).expect("the row driver applies");
		compared += fresh.diffs.len();
		let mut seen = lines(&fresh);
		let fresh = new_group.apply_members(batch).expect("the row driver applies");
		compared += fresh.iter().map(|member| member.diffs.len()).sum::<usize>();
		seen.extend(member_lines(&fresh));
		observed.push(seen);
	}
	assert_pinned("slots", &observed, SLOTS);
	assert_eq!(compared, 23, "the batches must reach open, update, rollover, late row, remove and seal");

	let jumped = change().insert(slot_row(11, "ETH", 120, 7.0)).build();
	let fresh = new_single.apply(jumped.clone()).expect("the row driver applies");
	assert_eq!(carried(&layout, &fresh)[0].2, Some(4.0), "the window open before the jump carries into it");
	let fresh = new_group.apply_members(jumped).expect("the row driver applies");
	for (member, fresh) in fresh.iter().enumerate() {
		assert_eq!(carried(&layout, fresh)[0].2, Some(4.0), "member {member} jumps from an open window");
	}

	let resumed = change().insert(slot_row(10, "BTC", 120, 7.0)).build();
	let fresh = new_single.apply(resumed.clone()).expect("the row driver applies");
	assert_eq!(carried(&layout, &fresh)[0].2, None, "a slot pair paused past window and drop starts fresh");
	let fresh = new_group.apply_members(resumed).expect("the row driver applies");
	for (member, fresh) in fresh.iter().enumerate() {
		assert_eq!(carried(&layout, fresh)[0].2, None, "member {member} of a paused slot pair starts fresh");
	}
}

#[test]
fn a_never_sealing_slot_carry_view_folds_past_its_immutable_span_as_the_old_driver_does() {
	// Fails when immutable never reaches the fold: a view with no seal keeps a plain row per window for ever.
	let with = ApplyWith {
		windows: Windows::Single(slots(10), Some(WithSpan::Slots(15))),
		drop: None,
		forget: None,
	};
	let mut new: NewSlots = mounted(NODE.0, with, slot_fields()).expect("the row driver mounts");
	let mut observed = Vec::new();
	let mut compared = 0;
	for (rn, slot) in [3, 12, 25, 38, 55, 41].into_iter().enumerate() {
		let trade = TestChangeBuilder::new().insert(slot_row(rn as u64 + 1, "BTC", slot, 1.0)).build();
		let fresh = new.apply(trade).expect("the row driver applies");
		compared += fresh.diffs.len();
		observed.push(lines(&fresh));
	}
	assert_pinned("never sealing", &observed, NEVER_SEALING);
	assert_eq!(compared, 7, "five opens and a late row that updates two windows");
	assert_eq!(held(&new, KeyspaceId::GUEST_ACCUMULATOR), 1, "only the window inside the immutable span is kept");

	let folded = TestChangeBuilder::new().insert(slot_row(9, "BTC", 4, 99.0)).build();
	let fresh = new.apply(folded).expect("the row driver applies");
	assert!(fresh.diffs.is_empty(), "a row below the folded windows must be dropped");
}

#[test]
fn a_never_sealing_slot_carry_view_writes_no_seal_index_row() {
	// Fails when a view with no seal lists its windows in the seal index: nothing ever reads or removes those rows.
	let with = ApplyWith {
		windows: Windows::Single(slots(10), Some(WithSpan::Slots(15))),
		drop: None,
		forget: None,
	};
	let mut new: NewSlots = mounted(NODE.0, with, slot_fields()).expect("the row driver mounts");
	let mut opened = 0;
	for (rn, slot) in [3, 12, 25, 38, 55, 41].into_iter().enumerate() {
		let trade = TestChangeBuilder::new().insert(slot_row(rn as u64 + 1, "BTC", slot, 1.0)).build();
		opened += new.apply(trade).expect("the row driver applies").diffs.len();
	}
	assert_eq!(opened, 7, "precondition: five windows open and a late row updates two");
	assert!(held(&new, KeyspaceId::GUEST_WINDOW_CELL) > 0, "precondition: the view holds its carry state");
	assert_eq!(
		new.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL),
		0,
		"a view that never seals must hold no seal index row"
	);
}
