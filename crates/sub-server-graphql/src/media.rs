// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

const EXACT: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaType {
	GraphqlResponse,
	Json,
}

impl MediaType {
	pub fn accepted(accept: Option<&str>) -> Option<Self> {
		let accept = accept.map(str::trim).filter(|accept| !accept.is_empty());
		let Some(accept) = accept else {
			return Some(MediaType::Json);
		};
		let ranges = accept.split(',').filter_map(range).collect::<Vec<_>>();
		let rank = |media: MediaType| {
			let (exact, quality) = ranges
				.iter()
				.filter_map(|(name, quality)| Some((media.closeness(name)?, *quality)))
				.max_by_key(|(closeness, _)| *closeness)?;
			(quality > 0).then_some((quality, exact))
		};
		match (rank(MediaType::GraphqlResponse), rank(MediaType::Json)) {
			(None, None) => None,
			(Some(graphql), json) if graphql.1 == EXACT && Some(graphql) >= json => {
				Some(MediaType::GraphqlResponse)
			}
			(Some(graphql), json) if Some(graphql) > json => Some(MediaType::GraphqlResponse),
			_ => Some(MediaType::Json),
		}
	}

	fn name(self) -> &'static str {
		match self {
			MediaType::GraphqlResponse => "application/graphql-response+json",
			MediaType::Json => "application/json",
		}
	}

	fn closeness(self, range: &str) -> Option<usize> {
		match range {
			"*/*" => Some(0),
			"application/*" => Some(1),
			range => (range == self.name()).then_some(EXACT),
		}
	}

	pub fn content_type(self) -> &'static str {
		match self {
			MediaType::GraphqlResponse => "application/graphql-response+json; charset=utf-8",
			MediaType::Json => "application/json; charset=utf-8",
		}
	}
}

pub fn is_json(content_type: Option<&str>) -> bool {
	let mut parts = content_type.unwrap_or_default().split(';').map(str::trim);
	parts.next().is_some_and(|name| name.eq_ignore_ascii_case("application/json"))
		&& parts.filter_map(|part| parameter(part, "charset"))
			.all(|charset| charset.trim_matches('"').eq_ignore_ascii_case("utf-8"))
}

fn range(text: &str) -> Option<(String, u16)> {
	let mut parts = text.split(';').map(str::trim);
	let name = parts.next()?.to_ascii_lowercase();
	let quality = match parts.find_map(|part| parameter(part, "q")) {
		Some(quality) => (quality.parse::<f32>().ok()?.clamp(0.0, 1.0) * 1000.0) as u16,
		None => 1000,
	};
	Some((name, quality))
}

fn parameter<'a>(part: &'a str, name: &str) -> Option<&'a str> {
	let (key, value) = part.split_once('=')?;
	key.trim().eq_ignore_ascii_case(name).then_some(value.trim())
}
