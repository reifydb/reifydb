// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	alloc::{Layout, alloc, dealloc, handle_alloc_error, realloc},
	fmt,
	mem::{align_of, size_of},
	ptr::{self, NonNull},
	slice,
};

use reifydb_value::value::Value;
use smallvec::{Array, SmallVec};

const _: () = assert!(align_of::<Value>() <= align_of::<Header>());

#[repr(C, align(16))]
struct Header {
	len: usize,
	cap: usize,
}

pub struct ThinValues(Option<NonNull<Header>>);

// SAFETY: ThinValues owns its allocation exclusively and Value is Send + Sync.
unsafe impl Send for ThinValues {}
// SAFETY: shared access only hands out &[Value].
unsafe impl Sync for ThinValues {}

fn layout(cap: usize) -> Layout {
	Layout::from_size_align(size_of::<Header>() + cap * size_of::<Value>(), align_of::<Header>()).unwrap()
}

impl ThinValues {
	pub const fn new() -> Self {
		ThinValues(None)
	}

	pub fn len(&self) -> usize {
		match self.0 {
			// SAFETY: a present pointer names a live header.
			Some(header) => unsafe { header.as_ref().len },
			None => 0,
		}
	}

	pub fn capacity(&self) -> usize {
		match self.0 {
			// SAFETY: a present pointer names a live header.
			Some(header) => unsafe { header.as_ref().cap },
			None => 0,
		}
	}

	pub fn heap_size(&self) -> usize {
		match self.0 {
			Some(_) => layout(self.capacity()).size(),
			None => 0,
		}
	}

	fn data(header: NonNull<Header>) -> *mut Value {
		// SAFETY: the values start right after the header inside the same allocation.
		unsafe { header.as_ptr().add(1).cast::<Value>() }
	}

	pub fn as_slice(&self) -> &[Value] {
		match self.0 {
			// SAFETY: the first len values are initialised.
			Some(header) => unsafe { slice::from_raw_parts(Self::data(header), header.as_ref().len) },
			None => &[],
		}
	}

	fn set_cap(&mut self, cap: usize) {
		let new_layout = layout(cap);
		let raw = match self.0 {
			// SAFETY: fresh allocation of a non-zero layout.
			None => unsafe { alloc(new_layout) },
			// SAFETY: the block was allocated with layout(old cap) and values are bitwise movable.
			Some(header) => unsafe {
				realloc(header.as_ptr().cast(), layout(header.as_ref().cap), new_layout.size())
			},
		};
		let Some(header) = NonNull::new(raw.cast::<Header>()) else {
			handle_alloc_error(new_layout);
		};
		let len = self.len_before_realloc(header);
		// SAFETY: header points at a block large enough for a header.
		unsafe {
			header.as_ptr().write(Header {
				len,
				cap,
			})
		};
		self.0 = Some(header);
	}

	fn len_before_realloc(&self, moved: NonNull<Header>) -> usize {
		match self.0 {
			// SAFETY: realloc preserved the header bytes at the new address.
			Some(_) => unsafe { moved.as_ref().len },
			None => 0,
		}
	}

	pub fn reserve_exact(&mut self, additional: usize) {
		let needed = self.len() + additional;
		if needed > self.capacity() {
			self.set_cap(needed);
		}
	}

	pub fn push(&mut self, value: Value) {
		let len = self.len();
		if len == self.capacity() {
			self.set_cap((len * 2).max(1));
		}
		let mut header = self.0.unwrap();
		// SAFETY: len < cap after the growth above.
		unsafe {
			Self::data(header).add(len).write(value);
			header.as_mut().len = len + 1;
		}
	}

	pub fn extend<I: IntoIterator<Item = Value>>(&mut self, values: I) {
		let values = values.into_iter();
		let (lower, _) = values.size_hint();
		if lower > 0 {
			self.reserve_exact(lower);
		}
		for value in values {
			self.push(value);
		}
	}

	pub fn truncate(&mut self, len: usize) {
		let Some(mut header) = self.0 else {
			return;
		};
		let old = self.len();
		if len >= old {
			return;
		}
		// SAFETY: the tail [len, old) is initialised and no longer reachable once len is lowered.
		unsafe {
			header.as_mut().len = len;
			ptr::drop_in_place(ptr::slice_from_raw_parts_mut(Self::data(header).add(len), old - len));
		}
	}

	pub fn from_smallvec<const N: usize>(mut values: SmallVec<[Value; N]>) -> Self
	where
		[Value; N]: Array<Item = Value>,
	{
		let mut thin = ThinValues::new();
		let len = values.len();
		if len == 0 {
			return thin;
		}
		thin.set_cap(len);
		let mut header = thin.0.unwrap();
		// SAFETY: the values are moved bitwise and the source forgets them through set_len(0).
		unsafe {
			ptr::copy_nonoverlapping(values.as_ptr(), Self::data(header), len);
			values.set_len(0);
			header.as_mut().len = len;
		}
		thin
	}

	pub fn into_smallvec<const N: usize>(mut self) -> SmallVec<[Value; N]>
	where
		[Value; N]: Array<Item = Value>,
	{
		let len = self.len();
		let mut values: SmallVec<[Value; N]> = SmallVec::with_capacity(len);
		if let Some(mut header) = self.0 {
			// SAFETY: the values are moved bitwise and this side forgets them through len = 0.
			unsafe {
				ptr::copy_nonoverlapping(Self::data(header), values.as_mut_ptr(), len);
				header.as_mut().len = 0;
				values.set_len(len);
			}
		}
		self.truncate(0);
		values
	}
}

impl Drop for ThinValues {
	fn drop(&mut self) {
		self.truncate(0);
		if let Some(header) = self.0 {
			// SAFETY: the block was allocated with layout(cap).
			unsafe { dealloc(header.as_ptr().cast(), layout(header.as_ref().cap)) };
		}
	}
}

impl Clone for ThinValues {
	fn clone(&self) -> Self {
		let mut thin = ThinValues::new();
		if self.len() > 0 {
			thin.reserve_exact(self.len());
			for value in self.as_slice() {
				thin.push(value.clone());
			}
		}
		thin
	}
}

impl fmt::Debug for ThinValues {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_list().entries(self.as_slice()).finish()
	}
}
