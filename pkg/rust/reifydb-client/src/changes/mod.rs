// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_value::value::change_op::ChangeOp;

use crate::{ChangeKind, FrameChange};

pub(crate) fn frames_to_changes(frames: Vec<Frame>) -> Vec<FrameChange> {
	frames.into_iter()
		.map(|frame| FrameChange {
			kind: read_op_kind(&frame),
			frame,
		})
		.collect()
}

pub(crate) fn read_op_kind(frame: &Frame) -> ChangeKind {
	match frame.op {
		Some(ChangeOp::Update) => ChangeKind::Update,
		Some(ChangeOp::Remove) => ChangeKind::Remove,
		Some(ChangeOp::Enter) => ChangeKind::Enter,
		Some(ChangeOp::Leave) => ChangeKind::Leave,
		Some(ChangeOp::Insert) | None => ChangeKind::Insert,
	}
}

#[cfg(test)]
mod tests;
