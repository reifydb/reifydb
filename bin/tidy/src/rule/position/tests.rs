// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Offset;

#[test]
fn an_offset_moves_forward_by_the_length_it_is_given() {
	// A cursor that stays put would scan the same byte forever, so advance must always move.
	assert_eq!(Offset::START.advance(3).bytes(), 3);
}
