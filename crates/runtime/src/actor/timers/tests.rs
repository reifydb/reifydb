// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::{actor::mailbox::create_mailbox, context::clock::Clock};

#[test]
fn a_full_mailbox_drops_the_tick_but_keeps_the_timer_armed() {
	let (actor, _mailbox) = create_mailbox::<u8>(Some(1), Clock::Real);
	assert_eq!(Repeat::after_send(actor.send(1)), Repeat::Keep, "precondition: the first send fits");

	let full = actor.send(2);
	assert!(matches!(full, Err(SendError::Full(_))), "precondition: capacity 1 must reject the second send");
	assert_eq!(Repeat::after_send(full), Repeat::Keep, "backpressure must not cancel a repeating timer");
}

#[test]
fn a_closed_mailbox_cancels_the_timer() {
	let (actor, mailbox) = create_mailbox::<u8>(Some(1), Clock::Real);
	drop(mailbox);

	let closed = actor.send(1);
	assert!(matches!(closed, Err(SendError::Closed(_))), "precondition: a dropped mailbox closes the channel");
	assert_eq!(Repeat::after_send(closed), Repeat::Cancel, "a dead actor must cancel its timer");
}
