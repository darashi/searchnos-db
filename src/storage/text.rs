use std::error::Error;

use ndb::{NdbNote, TagElement};
use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

use super::{FIELD_SEPARATOR, FNV_OFFSET_BASIS, FNV_PRIME};

pub(crate) fn normalize_searchable_kinds(searchable_kinds: Option<&[u32]>) -> Option<Vec<u32>> {
    let mut searchable_kinds = searchable_kinds?.to_vec();
    searchable_kinds.sort_unstable();
    searchable_kinds.dedup();
    Some(searchable_kinds)
}

/// Raise this whenever the text extracted for search changes, so sidecars
/// written under the earlier rules no longer look current.
const TEXT_RULES_VERSION: u32 = 1;

pub(crate) fn text_rules_hash(searchable_kinds: Option<&[u32]>) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    update_hash(&mut hash, b"version");
    update_hash(&mut hash, &TEXT_RULES_VERSION.to_le_bytes());
    match normalize_searchable_kinds(searchable_kinds) {
        None => update_hash(&mut hash, b"all"),
        Some(kinds) => {
            update_hash(&mut hash, b"kinds");
            for kind in kinds {
                update_hash(&mut hash, &kind.to_le_bytes());
            }
        }
    }
    hash
}

pub(crate) fn normalized_search_text(
    data: &[u8],
    searchable_kinds: Option<&[u32]>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let note = NdbNote::from_bytes(data)?;
    Ok(normalize_search_text(&searchable_content(&note, searchable_kinds)?).into_bytes())
}

pub(crate) fn search_terms(query: &str) -> Vec<String> {
    normalize_search_text(query)
        .split(' ')
        .filter(|term| !term.is_empty())
        .map(str::to_owned)
        .collect()
}

pub(crate) fn normalize_search_text(text: &str) -> String {
    text.nfkc()
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn tag_element_to_string(element: TagElement<'_>) -> Result<String, Box<dyn Error>> {
    Ok(match element {
        TagElement::Text(value) => value.to_owned(),
        TagElement::Id(_) => element.to_json_string()?,
    })
}

fn searchable_content(
    note: &NdbNote<'_>,
    searchable_kinds: Option<&[u32]>,
) -> Result<String, Box<dyn Error>> {
    if !is_search_indexed_kind(note.kind(), searchable_kinds) {
        return Ok(String::new());
    }

    let mut items = Vec::new();
    let content = note.content()?;
    match content_format(note.kind()) {
        ContentFormat::Text => items.push(content.to_owned()),
        ContentFormat::JsonStringValues => items.extend(json_string_values(content, None)),
        ContentFormat::JsonFields(fields) => {
            items.extend(json_string_values(content, Some(fields)))
        }
    }
    items.extend(tag_texts(note, searchable_tag_fields(note.kind()))?);

    Ok(items.join(FIELD_SEPARATOR))
}

fn is_search_indexed_kind(kind: u32, searchable_kinds: Option<&[u32]>) -> bool {
    searchable_kinds.is_none_or(|kinds| kinds.contains(&kind))
}

/// How the `content` field of a kind carries searchable text.
enum ContentFormat {
    /// The content is text and is indexed as is.
    Text,
    /// The content is a JSON object and all of its string values are indexed.
    JsonStringValues,
    /// The content is a JSON object and only the named string fields are indexed.
    JsonFields(&'static [&'static str]),
}

fn content_format(kind: u32) -> ContentFormat {
    match kind {
        // NIP-01 metadata, NIP-89 application handler (metadata-like)
        0 | 31_990 => ContentFormat::JsonStringValues,
        // NIP-28 channel creation and metadata
        40 | 41 => ContentFormat::JsonFields(&["name", "about"]),
        // NIP-15 stall, product, auction product
        30_017 | 30_018 | 30_020 => ContentFormat::JsonFields(&["name", "description"]),
        _ => ContentFormat::Text,
    }
}

/// A tag whose value is human-readable text: its name and the position of the text in it.
type TagField = (&'static str, usize);

const TITLE: TagField = ("title", 1);
const SUMMARY: TagField = ("summary", 1);
const DESCRIPTION: TagField = ("description", 1);
const NAME: TagField = ("name", 1);
const LOCATION: TagField = ("location", 1);

/// Tags indexed for full-text search, per kind, following the NIPs that define them.
///
/// Tags are listed per kind on purpose: the same tag name can carry unrelated data in
/// another kind (NIP-57 zap receipts put a JSON zap request in `description`).
fn searchable_tag_fields(kind: u32) -> &'static [TagField] {
    match kind {
        // NIP-7D thread, NIP-35 torrent, NIP-54 wiki, NIP-71 videos, NIP-B0 web bookmark
        11 | 2003 | 30_818 | 21 | 22 | 34_235 | 34_236 | 39_701 => &[TITLE],
        // NIP-68 picture
        20 => &[TITLE, LOCATION],
        // NIP-23 long-form content (capitalized names are accepted for older events)
        30_023 => &[TITLE, SUMMARY, ("Title", 1), ("Summary", 1)],
        // NIP-53 live event and meeting
        30_311 | 30_313 => &[TITLE, SUMMARY],
        // NIP-53 meeting space
        30_312 => &[("room", 1), SUMMARY],
        // NIP-52 calendar events, NIP-99 classified listings
        31_922 | 31_923 | 30_402 | 30_403 => &[TITLE, SUMMARY, LOCATION],
        // NIP-75 zap goal, NIP-94 file metadata
        9041 | 1063 => &[SUMMARY],
        // NIP-34 pull request and issue
        1618 | 1621 => &[("subject", 1)],
        // NIP-29 group metadata
        39_000 => &[NAME, ("about", 1)],
        // NIP-34 repository, NIP-58 badge definition, NIP-72 community, NIP-C0 code snippet
        30_617 | 30_009 | 34_550 | 1337 => &[NAME, DESCRIPTION],
        // NIP-CC geocache
        37_516 => &[NAME],
        // NIP-51 sets, NIP-52 calendar, NIP-5A sites, NIP-CC geocache list,
        // NIP-CD slash command, NIP-F4 podcast and episode
        30_000
        | 30_002..=30_008
        | 30_015
        | 30_029
        | 30_030
        | 30_063
        | 30_267
        | 31_924
        | 39_089
        | 39_092
        | 15_128
        | 35_128
        | 37_517
        | 31_992
        | 10_154
        | 54 => &[TITLE, DESCRIPTION],
        // NIP-84 highlight (quote highlight comment)
        9802 => &[("comment", 1)],
        // NIP-88 poll option label
        1068 => &[("option", 2)],
        _ => &[],
    }
}

fn json_string_values(content: &str, fields: Option<&[&str]>) -> Vec<String> {
    let Ok(Value::Object(object)) = serde_json::from_str::<Value>(content) else {
        return Vec::new();
    };

    object
        .iter()
        .filter(|(key, _)| fields.is_none_or(|fields| fields.contains(&key.as_str())))
        .filter_map(|(_, value)| match value {
            Value::String(value) => Some(value.clone()),
            _ => None,
        })
        .collect()
}

fn tag_texts(note: &NdbNote<'_>, fields: &[TagField]) -> Result<Vec<String>, Box<dyn Error>> {
    let mut items = Vec::new();
    if fields.is_empty() {
        return Ok(items);
    }

    for tag in note.tags() {
        let tag = tag?;
        let mut elements = tag.elements();
        let Some(name) = elements.next() else {
            continue;
        };
        let name = name?;
        let Ok(name) = name.as_str() else {
            continue;
        };
        let Some(position) = fields
            .iter()
            .find_map(|(field, position)| (*field == name).then_some(*position))
        else {
            continue;
        };

        let Some(value) = elements.nth(position - 1) else {
            continue;
        };
        items.push(tag_element_to_string(value?)?);
    }

    Ok(items)
}

fn update_hash(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(FNV_PRIME);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_search_text_applies_nfkc_lowercase_and_collapses_spaces() {
        assert_eq!(normalize_search_text("ＷＯＷ！"), "wow!");
        assert_eq!(normalize_search_text("ｶﾀｶﾅ"), "カタカナ");
        assert_eq!(
            normalize_search_text("  Hello\u{3000}\n World  "),
            "hello world"
        );
    }
}
