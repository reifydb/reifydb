// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookKind {
	Table,
	TableRow,
	RingBuffer,
	RingBufferRow,
	View,
	Namespace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookTarget {
	pub kind: HookKind,
	pub path: String,
}
