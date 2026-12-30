// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, sync::Arc};

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	writer::Writer,
};
use reifydb_model::{interface::catalog::flow::OperatorId, operator_with::ApplyWith};
use reifydb_value::{
	config::ExtensionParams,
	error::{Diagnostic, DiagnosticColumn, ValueError, operator_chain::OperatorChainEntry},
	fragment::{Fragment, StatementColumn, StatementLine},
	value::value_type::ValueType,
};

use crate::{
	error::SdkError,
	flow::port::{
		GuestPort, GuestPortCall, GuestPortClient, GuestPortReply, HostPort, HostPortCall, HostPortClient,
		HostPortEcho, HostPortReply, RangePage,
		codec::{PortDecode, PortEncode},
		message::{GuestTransport, HostTransport, PortError, decode_all, read_reply, reply},
		sample::{PortSample, sample},
		tests::{encoded, engine_text, invalid},
	},
};

const STATE_GET: u8 = 1;
const STATE_SET: u8 = 2;

struct Answers(Vec<u8>);

impl HostTransport for Answers {
	fn call(&mut self, _message: &[u8]) -> Result<Vec<u8>, SdkError> {
		Ok(self.0.clone())
	}
}

fn state_get_answered_with(message: Vec<u8>) -> String {
	let mut client = HostPortClient {
		transport: Answers(message),
	};
	engine_text(client.state_get(&[]))
}

fn refused_as<T>(message: &[u8], count: u32, least: usize, left: usize)
where
	T: for<'wire> PortDecode<'wire> + Debug + PartialEq,
{
	let text = format!("count {count} of items of at least {least} bytes exceeds the {left} bytes left");
	assert_eq!(decode_all::<T>(message), invalid(&text));
}

#[test]
fn a_forged_count_is_refused_by_the_count_check_itself() {
	// without the exact text a later end of input hides that the allocation already happened
	let state_get = [&[STATE_GET][..], &u32::MAX.to_le_bytes()].concat();
	assert_eq!(
		decode_all::<HostPortCall>(&state_get),
		invalid(&format!("count {} of items of at least 4 bytes exceeds the 0 bytes left", u32::MAX))
	);
	refused_as::<Vec<u64>>(&u32::MAX.to_le_bytes(), u32::MAX, 8, 0);
	refused_as::<Vec<()>>(&u32::MAX.to_le_bytes(), u32::MAX, 1, 0);
	refused_as::<Vec<u8>>(&[2, 0, 0, 0, 9], 2, 1, 1);
	let fifteen = [&2u32.to_le_bytes()[..], &[0; 15]].concat();
	refused_as::<Vec<u64>>(&fifteen, 2, 8, 15);
	let sixteen = [&2u32.to_le_bytes()[..], &[0; 16]].concat();
	assert_eq!(decode_all::<Vec<u64>>(&sixteen), Ok(vec![0, 0]));
}

#[test]
fn a_call_with_bytes_left_over_is_refused() {
	let mut message = [&[STATE_GET][..], &0u32.to_le_bytes()].concat();
	assert!(decode_all::<HostPortCall>(&message).is_ok());
	message.push(0);
	assert_eq!(decode_all::<HostPortCall>(&message), Err(DecodeError::TrailingBytes(1)));
}

#[test]
fn an_unknown_method_is_refused_with_its_port() {
	assert_eq!(decode_all::<HostPortCall>(&[200]), invalid("unknown HostPort tag 200 at byte 0"));
	assert_eq!(decode_all::<HostPortReply>(&[200]), invalid("unknown HostPort tag 200 at byte 0"));
	assert_eq!(decode_all::<GuestPortCall>(&[200]), invalid("unknown GuestPort tag 200 at byte 0"));
	assert_eq!(decode_all::<GuestPortReply>(&[200]), invalid("unknown GuestPort tag 200 at byte 0"));
}

#[test]
fn a_reply_is_status_method_value() {
	assert_eq!(reply(STATE_SET, Ok(HostPortReply::StateSet(()))).unwrap(), [0, STATE_SET]);
	let rows = HostPortReply::StateGet(vec![None, None]);
	assert_eq!(reply(STATE_GET, Ok(rows)).unwrap(), [0, STATE_GET, 2, 0, 0, 0, 0, 0]);
	let refused = reply::<HostPortReply>(STATE_GET, Err(SdkError::Other("no".to_string()))).unwrap();
	assert_eq!(refused[..2], [1, STATE_GET]);
}

#[test]
fn the_reply_of_another_method_is_loud() {
	assert_eq!(
		state_get_answered_with(vec![0, STATE_SET]),
		"Serialization error: HostPort::state_get was asked and method Some(2) answered"
	);
	let error = reply::<HostPortReply>(STATE_SET, Err(SdkError::Other("no".to_string()))).unwrap();
	assert_eq!(
		state_get_answered_with(error),
		"Serialization error: port method 1 was asked and method 2 answered with an error"
	);
}

#[test]
fn a_malformed_reply_is_loud() {
	assert_eq!(
		state_get_answered_with(vec![2, STATE_GET]),
		"Serialization error: port reply has the unknown status 2"
	);
	assert_eq!(
		state_get_answered_with(vec![0, STATE_GET, 0, 0, 0, 0, 0]),
		"Serialization error: malformed port message: trailing bytes: 1 remaining after decode"
	);
	assert_eq!(
		state_get_answered_with(Vec::new()),
		"Serialization error: malformed port message: unexpected EOF: expected 1 bytes, got 0"
	);
	let mut error = reply::<HostPortReply>(STATE_GET, Err(SdkError::Other("no".to_string()))).unwrap();
	error.push(0);
	assert_eq!(
		state_get_answered_with(error),
		"Serialization error: malformed port message: trailing bytes: 1 remaining after decode"
	);
}

#[test]
fn every_reply_cut_short_is_refused() {
	for page in RangePage::samples() {
		let message = reply(6, Ok(HostPortReply::StateRange(page))).unwrap();
		for end in 0..message.len() {
			assert!(read_reply::<HostPortReply>(6, &message[..end]).is_err(), "cut at {end}");
		}
	}
	let message = reply::<HostPortReply>(6, Err(ValueError(Box::new(diagnostic())).into())).unwrap();
	for end in 0..message.len() {
		let cut = read_reply::<HostPortReply>(6, &message[..end]);
		assert!(!matches!(cut, Ok(_) | Err(SdkError::Engine(_))), "an error cut at {end} passed as whole");
	}
}

pub(crate) fn diagnostic() -> Diagnostic {
	Diagnostic {
		code: "FLOW_001".to_string(),
		rql: Some("from test::t".to_string()),
		message: "outer".to_string(),
		column: Some(DiagnosticColumn {
			name: "a".to_string(),
			r#type: ValueType::list_of(ValueType::Int8),
		}),
		fragment: Fragment::Statement {
			source: Arc::from("from test::t"),
			range: 5..12,
			line: StatementLine(3),
			column: StatementColumn(6),
		},
		label: Some("label".to_string()),
		help: Some("help".to_string()),
		notes: vec!["one".to_string(), "two".to_string()],
		cause: Some(Box::new(Diagnostic {
			code: "INNER".to_string(),
			fragment: Fragment::Internal {
				text: Arc::from("inner text"),
			},
			..Diagnostic::default()
		})),
		operator_chain: Some(vec![OperatorChainEntry {
			node_id: 7,
			operator_name: "tvl".to_string(),
			operator_version: "1.2".to_string(),
		}]),
	}
}

#[test]
fn an_error_comes_back_whole() {
	let message = reply::<HostPortReply>(1, Err(ValueError(Box::new(diagnostic())).into())).unwrap();
	let Err(SdkError::Engine(ValueError(decoded))) = read_reply::<HostPortReply>(1, &message) else {
		panic!("the diagnostic must come back as an engine error");
	};
	assert_eq!(*decoded, diagnostic());
	// fragment equality looks at the text only, so the place is compared by hand
	let Fragment::Statement {
		source,
		range,
		line,
		column,
	} = &decoded.fragment
	else {
		panic!("the statement fragment became {:?}", decoded.fragment);
	};
	assert_eq!((&**source, range.clone(), line.0, column.0), ("from test::t", 5..12, 3, 6));
	assert!(matches!(decoded.cause.as_ref().unwrap().fragment, Fragment::Internal { .. }));
}

#[test]
fn an_error_without_a_code_keeps_its_text() {
	let message = reply::<HostPortReply>(1, Err(SdkError::Configuration("no window".to_string()))).unwrap();
	let Err(SdkError::Engine(error)) = read_reply::<HostPortReply>(1, &message) else {
		panic!("every error crosses as a diagnostic");
	};
	assert!(error.0.message.contains("no window"), "{}", error.0.message);
}

#[test]
fn a_fragment_that_does_not_fit_its_statement_is_refused() {
	let placed = |start: u32, end: u32, line: u32, column: u32| {
		let mut message = vec![1];
		message.extend(encoded("a\u{e4}b"));
		for number in [start, end, line, column] {
			message.extend(number.to_le_bytes());
		}
		decode_all::<Fragment>(&message).map(|fragment| fragment.text().to_string())
	};
	let statement = |start, end, line| placed(start, end, line, 0);
	assert_eq!(statement(0, 4, 1), Ok("a\u{e4}b".to_string()));
	assert_eq!(statement(0, 5, 1), invalid("fragment 0..5 is not a piece of its 4 byte statement"));
	assert_eq!(statement(3, 1, 1), invalid("fragment 3..1 is not a piece of its 4 byte statement"));
	assert_eq!(statement(0, 2, 1), invalid("fragment 0..2 is not a piece of its 4 byte statement"));
	assert_eq!(statement(0, 1, 0), invalid("fragment line 0, lines start at 1"));
	assert!(placed(0, 1, 1, 1 << 24).is_ok());
	assert_eq!(
		placed(0, 1, 1, u32::MAX),
		invalid("fragment column 4294967295 is past 16777216"),
		"the renderer pads a line up to the column, so this one asks for 4 GiB of spaces"
	);
}

#[test]
fn a_cause_chain_stops_at_the_nesting_limit_both_ways() {
	let chain = |depth: usize| {
		(0..depth).fold(Diagnostic::default(), |cause, _| Diagnostic {
			cause: Some(Box::new(cause)),
			..Diagnostic::default()
		})
	};
	assert_eq!(decode_all::<Diagnostic>(&encoded(&chain(128))).unwrap(), chain(128));
	let refused = reply::<HostPortReply>(1, Err(ValueError(Box::new(chain(129))).into()));
	assert_eq!(refused, Err(PortError::Unencodable(EncodeError::MaxDepthExceeded)));

	let flat = encoded(&Diagnostic::default());
	let mut level = flat.clone();
	*level.last_mut().unwrap() = 1;
	let forged = [level.repeat(10_000), flat].concat();
	assert!(matches!(decode_all::<Diagnostic>(&forged), Err(DecodeError::MaxDepthExceeded { .. })));
}

#[test]
fn a_guest_method_without_a_host_argument_cannot_call_the_host() {
	struct Caller;

	impl GuestTransport for Caller {
		fn call(&mut self, back: &mut impl HostPort, _message: &[u8]) -> Result<Vec<u8>, SdkError> {
			back.state_target(OperatorId(1))?;
			Ok(vec![0, 1])
		}
	}

	let refused = "no host call outside apply and on_timer";
	let mut client = GuestPortClient {
		transport: Caller,
	};
	let created = client.create(OperatorId(1), &sample::<ExtensionParams>(0), &ApplyWith::default());
	assert_eq!(engine_text(created), refused);
	assert_eq!(engine_text(client.describe()), refused);
	assert_eq!(engine_text(client.bind(&sample(0))), refused);
	assert_eq!(engine_text(client.sample()), refused);
	let mut host = HostPortEcho::default();
	let applied = client.apply(&mut host, sample(0), &sample(0), &[]);
	assert_eq!(
		engine_text(applied),
		"Serialization error: GuestPort::apply was asked and method Some(1) answered",
		"apply must reach its host"
	);
}

#[test]
fn a_value_that_cannot_be_encoded_is_an_error_and_no_message() {
	struct Refuses;

	impl PortEncode for Refuses {
		fn encode(&self, _writer: &mut Writer<'_>) -> Result<(), EncodeError> {
			Err(EncodeError::MaxDepthExceeded)
		}
	}

	assert_eq!(reply(0, Ok(Refuses)), Err(PortError::Unencodable(EncodeError::MaxDepthExceeded)));
}
