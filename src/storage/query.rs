use std::cmp::Ordering;
use std::error::Error;
use std::path::Path;

use super::SECONDS_PER_DAY;
use super::event::EventPacket;
use super::partition::partition_event_paths;
use super::search::{SearchIndex, search_candidate_indexes};
use super::text;
use super::visibility::{VisibilityIndex, VisibilityStore};
use crate::nostr::Filter;

pub(crate) fn partition_days(
    partitions_dir: &Path,
    filter: &Filter,
) -> Result<Vec<u64>, Box<dyn Error>> {
    Ok(partition_event_paths(partitions_dir)?
        .into_iter()
        .map(|(day, _)| day)
        .filter(|day| partition_day_overlaps_filter(*day, filter))
        .collect())
}

/// The filter's limit, lowered to the number of ids it lists: each id matches
/// at most one event, so a scan can stop once that many have been found.
pub(crate) fn effective_limit(filter: &Filter) -> Option<usize> {
    match &filter.ids {
        Some(ids) if !ids.is_empty() => {
            Some(filter.limit.map_or(ids.len(), |limit| limit.min(ids.len())))
        }
        _ => filter.limit,
    }
}

pub(crate) fn partition_day_overlaps_filter(unix_day: u64, filter: &Filter) -> bool {
    let day_start = unix_day.saturating_mul(SECONDS_PER_DAY);
    let day_end = day_start.saturating_add(SECONDS_PER_DAY - 1);
    let since = filter.since.map_or(0, |timestamp| timestamp.as_u64());
    let until = filter
        .until
        .map_or(u64::MAX, |timestamp| timestamp.as_u64());

    since <= day_end && until >= day_start
}

pub(crate) fn sort_packets(packets: &mut [EventPacket]) {
    packets.sort_by(compare_packets);
}

pub(crate) fn compare_packets(a: &EventPacket, b: &EventPacket) -> Ordering {
    b.created_at
        .cmp(&a.created_at)
        .then_with(|| a.id.cmp(&b.id))
}

pub(crate) fn retain_visible_packets(
    packets: &mut Vec<EventPacket>,
    visibility: &VisibilityIndex,
    visibility_store: &VisibilityStore,
) -> Result<(), Box<dyn Error>> {
    let mut visible = Vec::with_capacity(packets.len());
    for packet in packets.drain(..) {
        if visibility.is_visible(&packet)? {
            visible.push(packet);
        }
    }
    visibility_store.retain_visible(&mut visible)?;
    *packets = visible;
    Ok(())
}

pub(crate) fn filter_has_search_terms(filter: &Filter) -> bool {
    filter
        .search
        .as_ref()
        .is_some_and(|query| !text::search_terms(query).is_empty())
}

pub(crate) fn query_packets_with_index(
    packets: Vec<EventPacket>,
    search_index: Option<&SearchIndex>,
    filter: &Filter,
) -> Result<Vec<EventPacket>, Box<dyn Error>> {
    let candidate_indexes = search_candidate_indexes(search_index, filter)?;
    match candidate_indexes {
        Some(indexes) => indexes
            .into_iter()
            .filter_map(|index| packets.get(index).cloned())
            .filter_map(
                |packet| match packet.matches_filter_without_search(filter) {
                    Ok(true) => Some(Ok(packet)),
                    Ok(false) => None,
                    Err(err) => Some(Err(err)),
                },
            )
            .collect(),
        None => packets
            .into_iter()
            .filter_map(
                |packet| match packet.matches_filter_without_search(filter) {
                    Ok(true) => Some(Ok(packet)),
                    Ok(false) => None,
                    Err(err) => Some(Err(err)),
                },
            )
            .collect(),
    }
}
