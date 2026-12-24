// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use wasmtime::{AsContext, AsContextMut, Error, Memory, TypedFunc};

use crate::memory_bytes::MemoryBytes;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Piece {
	at: u32,
	len: u32,
}

impl Piece {
	pub(crate) fn new(at: u32, len: u32) -> Self {
		Self {
			at,
			len,
		}
	}

	pub(crate) fn unpack(packed: u64) -> Self {
		Self {
			at: (packed >> u32::BITS) as u32,
			len: packed as u32,
		}
	}

	pub(crate) fn pack(self) -> u64 {
		u64::from(self.at) << u32::BITS | u64::from(self.len)
	}

	pub(crate) fn parts(self) -> (u32, u32) {
		(self.at, self.len)
	}

	fn outside(self, memory: usize) -> Error {
		Error::msg(format!(
			"a guest message of {} bytes at {} lies outside the {memory} bytes of guest memory",
			self.len, self.at
		))
	}
}

#[derive(Clone)]
pub(crate) struct Mailbox {
	pub(crate) memory: Memory,
	pub(crate) alloc: TypedFunc<u32, u32>,
	pub(crate) message: MemoryBytes,
}

impl Mailbox {
	pub(crate) fn read<'store>(
		&self,
		store: &'store impl AsContext<Data: 'static>,
		piece: Piece,
	) -> Result<&'store [u8], Error> {
		let start = usize::try_from(piece.at)?;
		let len = usize::try_from(piece.len)?;
		self.check(len)?;
		let memory = self.memory.data(store);
		start.checked_add(len).and_then(|end| memory.get(start..end)).ok_or_else(|| piece.outside(memory.len()))
	}

	pub(crate) fn deliver(
		&self,
		mut store: impl AsContextMut<Data: 'static>,
		message: &[u8],
	) -> Result<Piece, Error> {
		self.check(message.len())?;
		let len = u32::try_from(message.len())?;
		let piece = Piece::new(self.alloc.call(&mut store, len)?, len);
		let start = usize::try_from(piece.at)?;
		let memory = self.memory.data_mut(&mut store);
		let size = memory.len();
		start.checked_add(message.len())
			.and_then(|end| memory.get_mut(start..end))
			.ok_or_else(|| piece.outside(size))?
			.copy_from_slice(message);
		Ok(piece)
	}

	fn check(&self, len: usize) -> Result<(), Error> {
		match len <= self.message.bytes() {
			true => Ok(()),
			false => Err(Error::msg(format!(
				"a message of {len} bytes exceeds the cap of {} bytes",
				self.message.bytes()
			))),
		}
	}
}
