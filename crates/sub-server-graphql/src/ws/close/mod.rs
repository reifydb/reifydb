// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use tokio_tungstenite::tungstenite::protocol::CloseFrame;

const TEXT_BYTES_MAX: usize = 123;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseReason {
	GoingAway,
	TooSlow,
	NotUnderstood(String),
	NotAcknowledged,
	Forbidden,
	NotFound(String),
	InitTimeout,
	IdInUse(String),
	SecondInit,
}

impl CloseReason {
	pub fn code(&self) -> u16 {
		match self {
			CloseReason::GoingAway => 1001,
			CloseReason::TooSlow => 1013,
			CloseReason::NotUnderstood(_) => 4400,
			CloseReason::NotAcknowledged => 4401,
			CloseReason::Forbidden => 4403,
			CloseReason::NotFound(_) => 4404,
			CloseReason::InitTimeout => 4408,
			CloseReason::IdInUse(_) => 4409,
			CloseReason::SecondInit => 4429,
		}
	}

	pub fn text(&self) -> String {
		match self {
			CloseReason::GoingAway => "Going away".to_string(),
			CloseReason::TooSlow => "Too slow".to_string(),
			CloseReason::NotUnderstood(reason) | CloseReason::NotFound(reason) => reason.clone(),
			CloseReason::NotAcknowledged => "Unauthorized".to_string(),
			CloseReason::Forbidden => "Forbidden".to_string(),
			CloseReason::InitTimeout => "Connection initialisation timeout".to_string(),
			CloseReason::IdInUse(id) => format!("Subscriber for {id} already exists"),
			CloseReason::SecondInit => "Too many initialisation requests".to_string(),
		}
	}

	pub fn frame(&self) -> CloseFrame {
		let mut text = self.text();
		text.truncate(text.floor_char_boundary(TEXT_BYTES_MAX));
		CloseFrame {
			code: self.code().into(),
			reason: text.into(),
		}
	}
}

#[cfg(test)]
mod tests;
