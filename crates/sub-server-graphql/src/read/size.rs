// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Write};

use super::{Answer, ReadStop};

const PUNCTUATION_BYTES: usize = 4;

pub struct AnswerSize {
	bytes: usize,
	max: usize,
}

impl AnswerSize {
	pub fn new(max: usize) -> Self {
		Self {
			bytes: 0,
			max,
		}
	}

	pub(crate) fn field(&mut self, key: &str, answer: Answer) -> Result<(String, Answer), ReadStop> {
		let mut length = Length(key.len() + PUNCTUATION_BYTES);
		match &answer {
			Answer::Value(value) => write!(length, "\"{value}\""),
			Answer::Failed(error) => write!(length, "{error}"),
			Answer::None => length.write_str("null"),
			Answer::Namespace(_) | Answer::One(_) => length.write_str("{}"),
			Answer::Many(rows) => {
				length.0 += "[]".len() + rows.len() * "{},".len();
				Ok(())
			}
		}
		.expect("counting a text never fails");
		self.bytes = self.bytes.saturating_add(length.0);
		if self.bytes > self.max {
			return Err(ReadStop::AnswerTooLarge {
				max: self.max,
			});
		}
		Ok((key.to_string(), answer))
	}
}

struct Length(usize);

impl Write for Length {
	fn write_str(&mut self, text: &str) -> fmt::Result {
		self.0 += text.len();
		Ok(())
	}
}
