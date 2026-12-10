// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, iter::once};

use reifydb_codec::tag::ValueKind;

use crate::{error::SdkError, flow::operator::column::sink::RowSink};

pub trait Row: Sized {
	const COLUMNS: &'static [(&'static str, ValueKind, bool)];
	const AVG_VAR_BYTES: usize = 0;

	fn encode_into<S: RowSink>(&self, sink: &mut S) -> Result<(), SdkError>;

	fn encode_rows<'r, S: RowSink, I: Iterator<Item = &'r Self> + Clone>(
		rows: I,
		sink: &mut S,
	) -> Result<(), SdkError>
	where
		Self: 'r,
	{
		for row in rows {
			row.encode_into(sink)?;
		}
		Ok(())
	}
}

pub trait OutputRows {
	type Key: Ord;
	type Row: Row;

	fn rows(self) -> impl Iterator<Item = (Option<Self::Key>, Self::Row)>;
}

impl<T: Row> OutputRows for T {
	type Key = ();
	type Row = T;

	fn rows(self) -> impl Iterator<Item = (Option<()>, T)> {
		once((None, self))
	}
}

impl<K: Ord, R: Row> OutputRows for BTreeMap<K, R> {
	type Key = K;
	type Row = R;

	fn rows(self) -> impl Iterator<Item = (Option<K>, R)> {
		self.into_iter().map(|(key, row)| (Some(key), row))
	}
}

#[doc(hidden)]
#[macro_export]
macro_rules! __row_body {
	($($fname:ident : $fty:ty),+ $(,)?) => {
		const COLUMNS: &'static [(&'static str, $crate::__codec::tag::ValueKind, bool)] = &[
			$((
				stringify!($fname),
				<$fty as $crate::flow::operator::column::cell::Cell>::COLUMN_TYPE,
				<$fty as $crate::flow::operator::column::cell::Cell>::OPTIONAL,
			),)+
		];

		const AVG_VAR_BYTES: usize = 0 $(+ <$fty as $crate::flow::operator::column::cell::Cell>::AVG_BYTES)+;

		fn encode_into<__S: $crate::flow::operator::column::sink::RowSink>(&self, e: &mut __S) -> Result<(), $crate::error::SdkError> {
			let mut __col = 0usize;
			$(
				<$fty as $crate::flow::operator::column::cell::Cell>::encode(&self.$fname, e, __col)?;
				__col += 1;
			)+
			let _ = __col;
			Ok(())
		}

		fn encode_rows<'__r, __S: $crate::flow::operator::column::sink::RowSink, __I: Iterator<Item = &'__r Self> + Clone>(
			rows: __I,
			e: &mut __S,
		) -> Result<(), $crate::error::SdkError>
		where
			Self: '__r,
		{
			let mut __col = 0usize;
			$(
				<$fty as $crate::flow::operator::column::cell::Cell>::encode_column(e, __col, rows.clone().map(|r| Some(&r.$fname)))?;
				__col += 1;
			)+
			let _ = __col;
			Ok(())
		}
	};
}

#[macro_export]
macro_rules! row {
	(impl ( $($gp:tt)+ ) for $name:ident<$($ga:ident),+ $(,)?> { $($fname:ident : $fty:ty),+ $(,)? }) => {
		impl $($gp)+ $crate::flow::operator::column::row::Row for $name<$($ga),+> {
			$crate::__row_body!($($fname : $fty),+);
		}
	};
	($name:ident { $($fname:ident : $fty:ty),+ $(,)? }) => {
		impl $crate::flow::operator::column::row::Row for $name {
			$crate::__row_body!($($fname : $fty),+);
		}
	};
}

#[cfg(test)]
mod tests;
