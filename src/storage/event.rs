use std::error::Error;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, Write};
use std::path::Path;

use ndb::NdbNote;

use crate::nostr::Filter;

use super::{IO_BUFFER_BYTES, SECONDS_PER_DAY, text};

/// The validated note and the exact text added to the hot search index.
pub(crate) struct LiveEvent<'a> {
    pub(super) note: NdbNote<'a>,
    pub(super) search_text: String,
}

impl LiveEvent<'_> {
    pub(crate) fn matches_filter(&self, filter: &Filter) -> Result<bool, Box<dyn Error>> {
        Ok(matches_fields(
            filter,
            self.note.id(),
            self.note.pubkey(),
            self.note.kind(),
            self.note.created_at(),
        ) && matches_tags(filter, &self.note)?
            && filter
                .search_terms
                .iter()
                .all(|term| self.search_text.contains(term)))
    }
}

#[derive(Clone)]
pub(crate) struct EventPacket {
    pub(crate) created_at: u64,
    pub(crate) id: [u8; 32],
    pub(crate) pubkey: [u8; 32],
    pub(crate) kind: u32,
    pub(crate) data: Vec<u8>,
}

impl EventPacket {
    pub(crate) fn from_data(data: Vec<u8>) -> Result<Self, Box<dyn Error>> {
        let note = NdbNote::from_bytes(&data)?;
        Ok(Self {
            created_at: note.created_at(),
            id: *note.id(),
            pubkey: *note.pubkey(),
            kind: note.kind(),
            data,
        })
    }

    pub(crate) fn unix_day(&self) -> u64 {
        self.created_at / SECONDS_PER_DAY
    }

    pub(crate) fn matches_filter_without_search(
        &self,
        filter: &Filter,
    ) -> Result<bool, Box<dyn Error>> {
        if !matches_fields(filter, &self.id, &self.pubkey, self.kind, self.created_at) {
            return Ok(false);
        }
        if filter.generic_tags.is_empty() {
            return Ok(true);
        }
        matches_tags(filter, &NdbNote::from_bytes(&self.data)?)
    }

    pub(crate) fn search_text(
        &self,
        searchable_kinds: Option<&[u32]>,
    ) -> Result<String, Box<dyn Error>> {
        text::normalized_search_text(&NdbNote::from_bytes(&self.data)?, searchable_kinds)
    }
}

fn matches_fields(
    filter: &Filter,
    id: &[u8; 32],
    pubkey: &[u8; 32],
    kind: u32,
    created_at: u64,
) -> bool {
    filter.ids.as_ref().is_none_or(|ids| ids.contains(id))
        && filter
            .authors
            .as_ref()
            .is_none_or(|authors| authors.contains(pubkey))
        && filter
            .kinds
            .as_ref()
            .is_none_or(|kinds| kinds.iter().any(|k| k.as_u32() == kind))
        && filter
            .since
            .is_none_or(|since| created_at >= since.as_u64())
        && filter
            .until
            .is_none_or(|until| created_at <= until.as_u64())
}

fn matches_tags(filter: &Filter, note: &NdbNote<'_>) -> Result<bool, Box<dyn Error>> {
    for (tag_name, values) in &filter.generic_tags {
        let mut found = false;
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
            if !tag_name.is_ascii() || name.as_bytes() != [*tag_name as u8] {
                continue;
            }

            let Some(value) = elements.next() else {
                continue;
            };
            if values.contains(&text::tag_element_to_string(value?)?) {
                found = true;
                break;
            }
        }

        if !found {
            return Ok(false);
        }
    }

    Ok(true)
}

pub(crate) fn read_event_packets_from_path(
    path: &Path,
) -> Result<Vec<EventPacket>, Box<dyn Error>> {
    match File::open(path) {
        Ok(mut file) => {
            read_event_packets(&mut file).map_err(|err| error_with_path("read events", path, err))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(error_with_path("open events", path, err)),
    }
}

pub(crate) fn error_with_path(
    action: &'static str,
    path: &Path,
    err: impl Into<Box<dyn Error>>,
) -> Box<dyn Error> {
    io::Error::other(format!("{action} {}: {}", path.display(), err.into())).into()
}

pub(crate) fn read_event_packets(file: &mut File) -> Result<Vec<EventPacket>, Box<dyn Error>> {
    file.rewind()?;
    let mut reader = BufReader::with_capacity(IO_BUFFER_BYTES, file);
    let mut packets = Vec::new();
    while let Some(packet) = read_event_packet(&mut reader)? {
        packets.push(packet);
    }
    Ok(packets)
}

pub(crate) fn read_event_packet(
    reader: &mut impl Read,
) -> Result<Option<EventPacket>, Box<dyn Error>> {
    let mut len_bytes = [0; size_of::<u32>()];
    match reader.read_exact(&mut len_bytes[..1]) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err.into()),
    }
    reader.read_exact(&mut len_bytes[1..])?;

    let len = u32::from_le_bytes(len_bytes);
    // A damaged length prefix must not cause an unbounded allocation before reading.
    let mut data = Vec::with_capacity((len as usize).min(64 * 1024));
    reader.take(u64::from(len)).read_to_end(&mut data)?;
    if data.len() != len as usize {
        return Err(
            io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete event payload").into(),
        );
    }

    EventPacket::from_data(data)
        .map(Some)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()).into())
}

pub(crate) fn write_packet(writer: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let len = u32::try_from(data.len())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(data)
}
