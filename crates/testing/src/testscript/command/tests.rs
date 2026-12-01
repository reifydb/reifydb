// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

macro_rules! arg {
	($value:expr) => {
		Argument {
			key: None,
			value: $value.to_string(),
		}
	};
	($key:expr => $value:expr) => {
		Argument {
			key: Some($key.to_string()),
			value: $value.to_string(),
		}
	};
}

macro_rules! cmd {
	($input:expr) => {{ crate::testscript::parser::tests::parse_command(&format!("{}\n", $input)).expect("invalid command") }};
}

#[test]
fn test_argument_name() {
	assert_eq!(arg!("value").name(), "value");
	assert_eq!(arg!("key" => "value").name(), "key");
}

#[test]
fn test_argument_parse() {
	assert_eq!(arg!("-1").parse::<i64>().unwrap(), -1_i64);
	assert_eq!(arg!("0").parse::<i64>().unwrap(), 0_i64);
	assert_eq!(arg!("1").parse::<i64>().unwrap(), 1_i64);

	assert_eq!(
		arg!("").parse::<i64>().unwrap_err().to_string(),
		"invalid argument '': cannot parse integer from empty string"
	);
	assert_eq!(
		arg!("foo").parse::<i64>().unwrap_err().to_string(),
		"invalid argument 'foo': invalid digit found in string"
	);

	assert!(!arg!("false").parse::<bool>().unwrap());
	assert!(arg!("true").parse::<bool>().unwrap());

	assert_eq!(
		arg!("").parse::<bool>().unwrap_err().to_string(),
		"invalid argument '': provided string was not `true` or `false`"
	);
}

#[test]
fn test_command_consume_args() {
	let cmd = cmd!("cmd foo key=value bar");
	assert_eq!(cmd.consume_args().rest(), vec![&cmd.args[0], &cmd.args[1], &cmd.args[2]]);
}

#[test]
fn test_argument_consumer_lookup() {
	let cmd = cmd!("cmd value key=value foo=bar key=other");

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup("unknown"), None);
	assert_eq!(args.lookup("value"), None);
	assert_eq!(args.rest().len(), 4);

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup("key"), Some(&cmd.args[3]));
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[2]]);

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup("foo"), Some(&cmd.args[2]));
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[1], &cmd.args[3]]);
}

#[test]
fn test_argument_consumer_lookup_parse() {
	let cmd = cmd!("cmd value key=1 foo=bar key=2");

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup_parse::<String>("unknown").unwrap(), None);
	assert_eq!(args.lookup_parse::<String>("value").unwrap(), None);
	assert_eq!(args.rest().len(), 4);

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup_parse("key").unwrap(), Some(2));
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[2]]);

	let mut args = cmd.consume_args();
	assert_eq!(args.lookup_parse("foo").unwrap(), Some("bar".to_string()));
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[1], &cmd.args[3]]);

	let mut args = cmd.consume_args();
	assert!(args.lookup_parse::<bool>("key").is_err());
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[1], &cmd.args[2], &cmd.args[3]]);
}

#[test]
fn test_argument_consumer_next() {
	let cmd = cmd!("cmd foo key=1 key=2 bar");

	let mut args = cmd.consume_args();
	assert_eq!(args.next(), Some(&cmd.args[0]));
	assert_eq!(args.next(), Some(&cmd.args[1]));
	assert_eq!(args.next(), Some(&cmd.args[2]));
	assert_eq!(args.next(), Some(&cmd.args[3]));
	assert_eq!(args.next(), None);
	assert!(args.rest().is_empty());

	let mut args = cmd.consume_args();
	assert_eq!(args.next_key(), Some(&cmd.args[1]));
	assert_eq!(args.next_key(), Some(&cmd.args[2]));
	assert_eq!(args.next_key(), None);
	assert_eq!(args.next(), Some(&cmd.args[0]));
	assert_eq!(args.next(), Some(&cmd.args[3]));
	assert_eq!(args.next(), None);
	assert!(args.rest().is_empty());

	let mut args = cmd.consume_args();
	assert_eq!(args.next_pos(), Some(&cmd.args[0]));
	assert_eq!(args.next_pos(), Some(&cmd.args[3]));
	assert_eq!(args.next_pos(), None);
	assert_eq!(args.next(), Some(&cmd.args[1]));
	assert_eq!(args.next(), Some(&cmd.args[2]));
	assert_eq!(args.next(), None);
	assert!(args.rest().is_empty());
}

#[test]
fn test_argument_consumer_reject_rest() {
	let cmd = cmd!("cmd");
	assert!(cmd.consume_args().reject_rest().is_ok());

	let cmd = cmd!("cmd value");
	let mut args = cmd.consume_args();
	assert_eq!(args.reject_rest().unwrap_err().to_string(), "invalid argument 'value'");
	assert!(!args.rest().is_empty());

	let cmd = cmd!("cmd key=value");
	let mut args = cmd.consume_args();
	assert_eq!(args.reject_rest().unwrap_err().to_string(), "invalid argument 'key'");
	assert!(!args.rest().is_empty());
}

#[test]
fn test_argument_consumer_rest() {
	let cmd = cmd!("cmd foo key=1 key=2 bar");

	let mut args = cmd.consume_args();
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[1], &cmd.args[2], &cmd.args[3]]);
	assert!(args.rest().is_empty());

	let mut args = cmd.consume_args();
	assert_eq!(args.rest_pos(), vec![&cmd.args[0], &cmd.args[3]]);
	assert!(args.rest_pos().is_empty());
	assert_eq!(args.rest(), vec![&cmd.args[1], &cmd.args[2]]);

	let mut args = cmd.consume_args();
	assert_eq!(args.rest_key(), vec![&cmd.args[1], &cmd.args[2]]);
	assert!(args.rest_key().is_empty());
	assert_eq!(args.rest(), vec![&cmd.args[0], &cmd.args[3]]);
}
