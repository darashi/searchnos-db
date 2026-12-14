use nostrwire::SortedSet;

use crate::search_text;

use super::{FilterError, Kind, Timestamp};

#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub ids: Option<SortedSet<[u8; 32]>>,
    pub authors: Option<SortedSet<[u8; 32]>>,
    pub kinds: Option<Vec<Kind>>,
    pub since: Option<Timestamp>,
    pub until: Option<Timestamp>,
    pub limit: Option<usize>,
    pub search_terms: Vec<String>,
    pub generic_tags: Vec<(char, Vec<String>)>,
}

impl Filter {
    pub fn new() -> Self {
        Self::default()
    }
}

#[cfg(test)]
impl Filter {
    pub fn ids(mut self, ids: impl Into<SortedSet<[u8; 32]>>) -> Self {
        self.ids = Some(ids.into());
        self
    }

    pub fn authors(mut self, authors: impl Into<SortedSet<[u8; 32]>>) -> Self {
        self.authors = Some(authors.into());
        self
    }

    pub fn kind(mut self, kind: Kind) -> Self {
        self.kinds.get_or_insert_with(Vec::new).push(kind);
        self
    }

    pub fn since(mut self, timestamp: Timestamp) -> Self {
        self.since = Some(timestamp);
        self
    }

    pub fn until(mut self, timestamp: Timestamp) -> Self {
        self.until = Some(timestamp);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn search(mut self, query: &str) -> Self {
        self.search_terms = search_text::terms(query);
        self
    }

    pub fn tag(mut self, tag: char, value: impl Into<String>) -> Self {
        if !tag.is_ascii_alphabetic() {
            return self;
        }
        let value = value.into();
        if value.is_empty() {
            return self;
        }
        if let Some((_, existing)) = self
            .generic_tags
            .iter_mut()
            .find(|(existing_tag, _)| existing_tag == &tag)
        {
            existing.push(value);
        } else {
            self.generic_tags.push((tag, vec![value]));
        }
        self
    }
}

impl Filter {
    /// Parse a JSON array of filters, or a single filter object.
    ///
    /// Fields that NIP-01 and NIP-50 do not define are rejected: a misspelled
    /// field would otherwise silently widen the query to everything.
    pub fn from_json(text: &str) -> Result<Vec<Self>, FilterError> {
        let filters: Vec<nostrwire::Filter> = if text.trim_start().starts_with('{') {
            vec![nostrwire::Filter::from_json(text)?]
        } else {
            nostrwire::Filters::from_json(text)?.into_iter().collect()
        };
        if let Some((field, _)) = filters.iter().find_map(|filter| filter.extra.first()) {
            return Err(FilterError::UnknownField(field.as_str().to_owned()));
        }
        Ok(filters.into_iter().map(Self::from).collect())
    }

    /// NIP-01: a filter with an empty list matches no events.
    pub(crate) fn can_match(&self) -> bool {
        self.ids.as_ref().is_none_or(|ids| !ids.is_empty())
            && self
                .authors
                .as_ref()
                .is_none_or(|authors| !authors.is_empty())
            && self.kinds.as_ref().is_none_or(|kinds| !kinds.is_empty())
            && self
                .generic_tags
                .iter()
                .all(|(_, values)| !values.is_empty())
    }

    /// Encode filters as the JSON array that [`Filter::from_json`] parses.
    #[cfg(test)]
    pub fn to_json(filters: &[Self]) -> String {
        filters
            .iter()
            .map(nostrwire::Filter::from)
            .collect::<nostrwire::Filters>()
            .to_json()
    }
}

impl From<nostrwire::Filter> for Filter {
    fn from(filter: nostrwire::Filter) -> Self {
        Self {
            ids: filter.ids,
            authors: filter.authors,
            kinds: filter
                .kinds
                .map(|kinds| kinds.into_iter().map(Kind::from_u16).collect()),
            // created_at is unsigned, so a negative bound is the same as zero.
            since: filter
                .since
                .map(|since| Timestamp::from_secs(since.max(0) as u64)),
            until: filter
                .until
                .map(|until| Timestamp::from_secs(until.max(0) as u64)),
            limit: filter
                .limit
                .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            search_terms: filter
                .search
                .as_deref()
                .map_or_else(Vec::new, search_text::terms),
            generic_tags: filter
                .tags
                .into_iter()
                .map(|(name, values)| {
                    let name = name.as_str().chars().next().expect("a one-letter name");
                    (name, values.into_iter().collect())
                })
                .collect(),
        }
    }
}

#[cfg(test)]
impl From<&Filter> for nostrwire::Filter {
    fn from(filter: &Filter) -> Self {
        Self {
            ids: filter.ids.clone(),
            authors: filter.authors.clone(),
            kinds: filter
                .kinds
                .as_ref()
                .map(|kinds| kinds.iter().map(|kind| kind.as_u16()).collect()),
            tags: filter
                .generic_tags
                .iter()
                .map(|(name, values)| {
                    let name = nostrwire::TagName::new(name.encode_utf8(&mut [0; 4]))
                        .expect("a one-letter name");
                    (name, values.iter().cloned().collect())
                })
                .collect(),
            since: filter.since.map(|since| since.as_u64() as i64),
            until: filter.until.map(|until| until.as_u64() as i64),
            limit: filter.limit.map(|limit| limit as u64),
            search: (!filter.search_terms.is_empty()).then(|| filter.search_terms.join(" ")),
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Filter, FilterError};

    #[test]
    fn parses_an_array_or_a_single_object() {
        let filters = Filter::from_json(r##"[{"kinds":[1]},{"#t":["rust"],"limit":2}]"##).unwrap();
        assert_eq!(filters.len(), 2);
        assert_eq!(
            filters[1].generic_tags,
            vec![('t', vec!["rust".to_string()])]
        );
        assert_eq!(filters[1].limit, Some(2));

        let filters = Filter::from_json(r#"{"search":"ＲＵＳＴ  nostr rust"}"#).unwrap();
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].search_terms, ["nostr", "rust"]);
    }

    #[test]
    fn rejects_unknown_fields_and_multi_letter_tags() {
        for (json, field) in [
            (r#"[{"kinds":[1]},{"foo":"bar"}]"#, "foo"),
            (r##"{"#ab":["x"]}"##, "#ab"),
            (r##"[{"#1":["x"]}]"##, "#1"),
        ] {
            assert!(
                matches!(Filter::from_json(json), Err(FilterError::UnknownField(f)) if f == field),
                "{json}"
            );
        }
    }

    #[test]
    fn rejects_uppercase_ids() {
        let upper = "AB".repeat(32);
        assert!(Filter::from_json(&format!(r#"[{{"ids":["{upper}"]}}]"#)).is_err());
    }
}
