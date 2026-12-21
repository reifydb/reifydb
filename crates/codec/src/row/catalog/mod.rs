// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use crate::row::bytes::{
	CATALOG_HEADER_SIZE, EncodedBytes, EncodedRowBuilder, RowBuilder, internal::Internal, read_defined_at,
};

#[repr(transparent)]
#[derive(Debug, Clone, PartialEq)]
pub struct EncodedCatalogRow(EncodedBytes);

impl EncodedCatalogRow {
	pub fn view(bytes: &EncodedBytes) -> &Self {
		// SAFETY: EncodedCatalogRow is repr(transparent) over EncodedBytes, so the pointer cast preserves
		// layout, and the returned reference borrows the same allocation for the same lifetime.
		unsafe { &*(bytes as *const EncodedBytes as *const Self) }
	}

	pub fn bytes(&self) -> &EncodedBytes {
		&self.0
	}

	pub fn as_slice(&self) -> &[u8] {
		self.0.as_slice()
	}

	pub fn into_bytes(self) -> EncodedBytes {
		self.0
	}

	#[inline]
	pub fn is_defined(&self, index: usize) -> bool {
		read_defined_at(&self.0, CATALOG_HEADER_SIZE, index)
	}

	pub fn body(&self) -> &[u8] {
		&self.0[CATALOG_HEADER_SIZE..]
	}

	pub fn body_mut(&mut self) -> &mut [u8] {
		&mut self.0.make_mut()[CATALOG_HEADER_SIZE..]
	}

	pub fn len(&self) -> usize {
		self.0.len()
	}

	pub fn is_empty(&self) -> bool {
		self.body().is_empty()
	}

	pub fn thaw(self) -> EncodedCatalogRowBuilder {
		EncodedCatalogRowBuilder(self.0.thaw())
	}
}

impl From<EncodedBytes> for EncodedCatalogRow {
	fn from(bytes: EncodedBytes) -> Self {
		Self(bytes)
	}
}

impl From<EncodedCatalogRow> for EncodedBytes {
	fn from(row: EncodedCatalogRow) -> Self {
		row.0
	}
}

#[repr(transparent)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedCatalogRowBuilder(EncodedRowBuilder);

impl EncodedCatalogRowBuilder {
	pub(crate) fn wrap(builder: EncodedRowBuilder) -> Self {
		Self(builder)
	}

	#[inline]
	pub fn is_defined(&self, index: usize) -> bool {
		read_defined_at(self.as_slice(), CATALOG_HEADER_SIZE, index)
	}

	pub fn body(&self) -> &[u8] {
		&self.as_slice()[CATALOG_HEADER_SIZE..]
	}

	pub fn freeze(self) -> EncodedCatalogRow {
		EncodedCatalogRow(self.0.freeze())
	}
}

impl Internal for EncodedCatalogRowBuilder {
	fn buffer(&self) -> &Vec<u8> {
		self.0.buffer()
	}

	fn buffer_mut(&mut self) -> &mut Vec<u8> {
		self.0.buffer_mut()
	}

	fn take_buffer(self) -> Vec<u8> {
		self.0.take_buffer()
	}
}

impl Deref for EncodedCatalogRowBuilder {
	type Target = [u8];

	fn deref(&self) -> &Self::Target {
		self.as_slice()
	}
}
