// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[doc(hidden)]
#[macro_export]
macro_rules! extern_c_operator_symbol {
	() => {
		"reifydb_operator"
	};
}

#[macro_export]
macro_rules! export_operator {
	($operator:ty, extern_c) => {
		const _: () = {
			#[unsafe(export_name = $crate::extern_c_operator_symbol!())]
			static TABLE: $crate::flow::port::shim::extern_c::ExternCTable =
				$crate::flow::port::shim::extern_c::ExternCTable::of::<
					$crate::flow::operator::kind::Mounted<$operator>,
				>();
		};
	};
	($operator:ty, wasm) => {
		const _: () = {
			::std::thread_local! {
				static GUEST: ::std::cell::RefCell<
					$crate::flow::operator::binding::OperatorGuest<
						$crate::flow::operator::kind::Mounted<$operator>,
					>,
				> = ::std::cell::RefCell::new($crate::flow::port::shim::Shim::guest(
					&$crate::flow::port::shim::wasm::Wasm,
				));
			}

			#[unsafe(no_mangle)]
			extern "C" fn abi_tag() -> u64 {
				$crate::flow::port::shim::wasm::abi_tag()
			}

			#[unsafe(no_mangle)]
			extern "C" fn alloc(len: usize) -> *mut u8 {
				$crate::flow::port::shim::wasm::alloc(len)
			}

			#[unsafe(no_mangle)]
			unsafe extern "C" fn dealloc(message: *mut u8, len: usize) {
				// SAFETY: the host gives back a reply of `call` once, with its length.
				unsafe { $crate::flow::port::shim::wasm::dealloc(message, len) }
			}

			#[unsafe(no_mangle)]
			unsafe extern "C" fn call(message: *mut u8, len: usize) -> u64 {
				// SAFETY: the host hands over a buffer of `alloc` that it wrote in full and never uses
				// again.
				GUEST.with(|guest| unsafe { $crate::flow::port::shim::wasm::call(guest, message, len) })
			}
		};
	};
}
