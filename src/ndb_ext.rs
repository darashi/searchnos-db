use ndb::{NdbNote, NdbNoteBuf, TagElement};

use crate::nostr::EventError;

pub(crate) fn to_ndb_note_buf(json: &str) -> Result<NdbNoteBuf, ndb::Error> {
    NdbNoteBuf::from_json(json)
}

pub(crate) fn from_ndb_note(bytes: &[u8]) -> Result<String, ndb::Error> {
    NdbNote::from_bytes(bytes)?.to_json_string()
}

/// Check the note's ID and BIP-340 signature with nostrwire.
pub(crate) fn verify_note(note: &NdbNote<'_>) -> Result<(), EventError> {
    let kind = u16::try_from(note.kind())
        .map_err(|_| EventError::InvalidJson(format!("kind {} exceeds 65535", note.kind())))?;
    let created_at = i64::try_from(note.created_at()).map_err(|_| {
        EventError::InvalidJson(format!("created_at {} is out of range", note.created_at()))
    })?;
    // The note was validated when it was built, so its tags can be read
    // without checking each element again.
    let trusted = note.as_trusted();
    let tags = trusted
        .tags()
        .map(|tag| tag.elements().map(IdElement::from));
    let id = nostrwire::event_id(note.pubkey(), created_at, kind, tags, trusted.content())
        .ok_or_else(|| EventError::InvalidJson("a tag is empty".to_owned()))?;
    if &id != note.id() {
        return Err(EventError::InvalidId);
    }
    if !nostrwire::verify_signature(note.pubkey(), &id, note.sig()) {
        return Err(EventError::InvalidSignature);
    }
    Ok(())
}

/// A tag element as the string an event ID is computed over: ndb keeps
/// 64-digit lowercase hex as 32 bytes, which this spells out again.
enum IdElement<'a> {
    Text(&'a str),
    Hex([u8; 64]),
}

impl<'a> From<TagElement<'a>> for IdElement<'a> {
    fn from(element: TagElement<'a>) -> Self {
        match element {
            TagElement::Text(text) => Self::Text(text),
            TagElement::Id(id) => {
                const DIGITS: &[u8; 16] = b"0123456789abcdef";
                let mut hex = [0; 64];
                for (pair, byte) in hex.as_chunks_mut::<2>().0.iter_mut().zip(id) {
                    *pair = [
                        DIGITS[usize::from(byte >> 4)],
                        DIGITS[usize::from(byte & 15)],
                    ];
                }
                Self::Hex(hex)
            }
        }
    }
}

impl AsRef<str> for IdElement<'_> {
    fn as_ref(&self) -> &str {
        match self {
            Self::Text(text) => text,
            Self::Hex(hex) => std::str::from_utf8(hex).expect("hex digits are ASCII"),
        }
    }
}
