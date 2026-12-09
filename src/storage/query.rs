use std::cmp::Ordering;

use super::SECONDS_PER_DAY;
use super::event::EventPacket;
use crate::nostr::Filter;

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

pub(crate) fn compare_packets(a: &EventPacket, b: &EventPacket) -> Ordering {
    b.created_at
        .cmp(&a.created_at)
        .then_with(|| a.id.cmp(&b.id))
}
