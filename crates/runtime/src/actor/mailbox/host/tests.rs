// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::time::Duration;

use super::*;
use crate::context::clock::MockClock;

#[test]
fn a_message_carries_the_clock_instant_of_its_send() {
	let mock = MockClock::new(1_000);
	let clock = Clock::Mock(mock.clone());
	let (actor, mailbox) = create_mailbox::<u8>(None, clock.clone());

	assert!(actor.send(7).is_ok(), "precondition: an open mailbox takes the message");
	mock.advance_millis(250);

	let (sent_at, message) = mailbox.rx.try_recv().expect("the sent message must be in the mailbox");
	assert_eq!(message, 7);
	assert_eq!(clock.instant().duration_since(&sent_at), Duration::from_millis(250));
}

#[test]
fn a_blocking_send_carries_the_clock_instant_of_its_send() {
	let mock = MockClock::new(1_000);
	let clock = Clock::Mock(mock.clone());
	let (actor, mailbox) = create_mailbox::<u8>(None, clock.clone());

	assert!(actor.send_blocking(7).is_ok(), "precondition: an open mailbox takes the message");
	mock.advance_millis(40);

	let (sent_at, _) = mailbox.rx.try_recv().expect("the sent message must be in the mailbox");
	assert_eq!(clock.instant().duration_since(&sent_at), Duration::from_millis(40));
}

#[test]
fn a_refused_send_hands_back_the_message_without_its_stamp() {
	let (actor, mailbox) = create_mailbox::<u8>(Some(1), Clock::Real);
	assert!(actor.send(1).is_ok(), "precondition: the first send fits");

	assert!(matches!(actor.send(2), Err(SendError::Full(2))));
	drop(mailbox);
	assert!(matches!(actor.send_blocking(3), Err(SendError::Closed(3))));
}
