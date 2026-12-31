// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Write;

use reifydb_rql_graphql::{
	RqlGraphqlError, document::position::Pos, parse::error::ParseError, schema::address::AddressError,
};
use reifydb_sub_server::auth::AuthError;
use reifydb_value::value::Value;
use serde_json::to_string;

use crate::{
	read::{Answer, Node, ReadError, ReadStop},
	request::BodyError,
};

pub const ERRORS_MAX: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathPart {
	Key(String),
	Index(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphqlError {
	pub message: String,
	pub locations: Vec<Pos>,
	pub path: Vec<PathPart>,
	pub code: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
	Complete,
	Partial,
	NotReadable,
	Refused,
	Denied,
	NotFound,
	Unidentified(AuthError),
	TimedOut,
	Unavailable,
}

#[derive(Debug, PartialEq)]
pub struct GraphqlResponse {
	pub outcome: Outcome,
	pub data: Option<Node>,
	pub errors: Vec<GraphqlError>,
	pub errors_left_out: usize,
}

impl GraphqlResponse {
	pub(crate) fn without_data(outcome: Outcome, message: String, locations: Vec<Pos>) -> Self {
		Self {
			outcome,
			data: None,
			errors: vec![GraphqlError {
				message,
				locations,
				path: Vec::new(),
				code: None,
			}],
			errors_left_out: 0,
		}
	}

	pub fn answer(node: Node) -> Self {
		let mut found = Found {
			errors: Vec::new(),
			left_out: 0,
			path: Vec::new(),
		};
		found.visit_node(&node);
		Self {
			outcome: match found.errors.is_empty() {
				true => Outcome::Complete,
				false => Outcome::Partial,
			},
			data: Some(node),
			errors: found.errors,
			errors_left_out: found.left_out,
		}
	}

	pub fn denied(message: String) -> Self {
		Self::without_data(Outcome::Denied, message, Vec::new())
	}

	pub fn unidentified(error: AuthError) -> Self {
		let message = error.refusal().message.to_string();
		Self::without_data(Outcome::Unidentified(error), message, Vec::new())
	}

	pub fn too_long(bytes_max: usize) -> Self {
		Self::without_data(Outcome::Refused, format!("the query is longer than {bytes_max} bytes"), Vec::new())
	}

	pub fn too_many_operations(operations_max: usize) -> Self {
		let message = format!("at most {operations_max} operations can run at once on one connection");
		Self::without_data(Outcome::Refused, message, Vec::new())
	}

	pub fn unavailable() -> Self {
		Self::without_data(
			Outcome::Unavailable,
			"the server cannot answer right now, try again".to_string(),
			Vec::new(),
		)
	}

	pub fn to_json(&self) -> String {
		let mut out = String::from("{");
		if let Some(data) = &self.data {
			out.push_str("\"data\":");
			write_node(&mut out, data);
		}
		if !self.errors.is_empty() {
			if self.data.is_some() {
				out.push(',');
			}
			out.push_str("\"errors\":");
			write_list(&mut out, &self.errors, write_error);
		}
		if self.errors_left_out > 0 {
			write!(out, ",\"extensions\":{{\"errorsLeftOut\":{}}}", self.errors_left_out).unwrap();
		}
		out.push('}');
		out
	}
}

impl From<BodyError> for GraphqlResponse {
	fn from(error: BodyError) -> Self {
		let outcome = match error {
			BodyError::NotJson(_) => Outcome::NotReadable,
			BodyError::Malformed {
				..
			} => Outcome::Refused,
		};
		Self::without_data(outcome, error.to_string(), Vec::new())
	}
}

impl From<AddressError> for GraphqlResponse {
	fn from(error: AddressError) -> Self {
		Self::without_data(Outcome::NotFound, error.to_string(), Vec::new())
	}
}

impl From<ParseError> for GraphqlResponse {
	fn from(error: ParseError) -> Self {
		let pos = match &error {
			ParseError::Syntax {
				start,
				..
			} => *start,
			ParseError::TooDeep {
				pos,
				..
			} => *pos,
		};
		Self::without_data(Outcome::NotReadable, error.to_string(), vec![pos])
	}
}

impl From<RqlGraphqlError> for GraphqlResponse {
	fn from(error: RqlGraphqlError) -> Self {
		let mut faults = error.faults();
		let left_out = faults.len().saturating_sub(ERRORS_MAX);
		faults.truncate(ERRORS_MAX);
		let errors = faults.into_iter().map(|fault| GraphqlError {
			message: fault.message,
			locations: fault.positions,
			path: Vec::new(),
			code: None,
		});
		Self {
			outcome: Outcome::Refused,
			data: None,
			errors: errors.collect(),
			errors_left_out: left_out,
		}
	}
}

impl From<ReadStop> for GraphqlResponse {
	fn from(stop: ReadStop) -> Self {
		let outcome = match stop {
			ReadStop::TooManyRows {
				..
			}
			| ReadStop::AnswerTooLarge {
				..
			} => Outcome::Refused,
			ReadStop::TimedOut => Outcome::TimedOut,
			ReadStop::Unexpected {
				..
			} => panic!("{stop}"),
		};
		Self::without_data(outcome, stop.to_string(), Vec::new())
	}
}

struct Found {
	errors: Vec<GraphqlError>,
	left_out: usize,
	path: Vec<PathPart>,
}

impl Found {
	fn visit_node(&mut self, node: &Node) {
		for (key, answer) in &node.fields {
			self.path.push(PathPart::Key(key.clone()));
			self.visit_answer(answer);
			self.path.pop();
		}
	}

	fn visit_answer(&mut self, answer: &Answer) {
		match answer {
			Answer::Value(_) | Answer::None => {}
			Answer::Namespace(node) | Answer::One(node) => self.visit_node(node),
			Answer::Many(nodes) => {
				for (index, node) in nodes.iter().enumerate() {
					self.path.push(PathPart::Index(index));
					self.visit_node(node);
					self.path.pop();
				}
			}
			Answer::Failed(_) if self.errors.len() == ERRORS_MAX => self.left_out += 1,
			Answer::Failed(error) => {
				let (ReadError::Rql {
					pos,
					..
				}
				| ReadError::PolicyFailed {
					pos,
					..
				}
				| ReadError::SeveralRows {
					pos,
					..
				}
				| ReadError::Infinite {
					pos,
					..
				}
				| ReadError::UnnamedValue {
					pos,
					..
				}) = error;
				self.errors.push(GraphqlError {
					message: error.to_string(),
					locations: vec![*pos],
					path: self.path.clone(),
					code: None,
				});
			}
		}
	}
}

pub(crate) fn write_text(out: &mut String, text: &str) {
	out.push_str(&to_string(text).expect("a text is always valid JSON"));
}

pub(crate) fn write_list<T>(out: &mut String, items: &[T], write_item: impl Fn(&mut String, &T)) {
	out.push('[');
	for (index, item) in items.iter().enumerate() {
		if index > 0 {
			out.push(',');
		}
		write_item(out, item);
	}
	out.push(']');
}

fn write_node(out: &mut String, node: &Node) {
	out.push('{');
	for (index, (key, answer)) in node.fields.iter().enumerate() {
		if index > 0 {
			out.push(',');
		}
		write_text(out, key);
		out.push(':');
		write_answer(out, answer);
	}
	out.push('}');
}

fn write_answer(out: &mut String, answer: &Answer) {
	match answer {
		Answer::Value(value) => write_value(out, value),
		Answer::Namespace(node) | Answer::One(node) => write_node(out, node),
		Answer::Many(nodes) => write_list(out, nodes, write_node),
		Answer::None | Answer::Failed(_) => out.push_str("null"),
	}
}

fn write_value(out: &mut String, value: &Value) {
	match value {
		Value::None {
			..
		} => out.push_str("null"),
		Value::Bool(_)
		| Value::Int8(_)
		| Value::Int16(_)
		| Value::Int32(_)
		| Value::Uint8(_)
		| Value::Uint16(_)
		| Value::Float32(_)
		| Value::Float64(_) => write!(out, "{value}").unwrap(),
		Value::List(items, _) => write_list(out, items, write_value),
		Value::Duration(duration) => write_text(out, &duration.to_iso_string()),
		other => write_text(out, &other.to_string()),
	}
}

pub(crate) fn write_error(out: &mut String, error: &GraphqlError) {
	out.push_str("{\"message\":");
	write_text(out, &error.message);
	if !error.locations.is_empty() {
		out.push_str(",\"locations\":");
		write_list(out, &error.locations, |out, pos| {
			write!(out, "{{\"line\":{},\"column\":{}}}", pos.line, pos.column).unwrap()
		});
	}
	if !error.path.is_empty() {
		out.push_str(",\"path\":");
		write_list(out, &error.path, |out, part| match part {
			PathPart::Key(key) => write_text(out, key),
			PathPart::Index(index) => write!(out, "{index}").unwrap(),
		});
	}
	if let Some(code) = &error.code {
		out.push_str(",\"extensions\":{\"code\":");
		write_text(out, code);
		out.push('}');
	}
	out.push('}');
}
