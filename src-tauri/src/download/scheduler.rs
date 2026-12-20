use crate::types::{HttpBlockState, HttpBlockStatus, HttpStreamState, HttpStreamStatus};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptKind {
    Primary,
    Hedge,
    Split,
}

#[derive(Debug, Clone)]
pub struct AttemptView {
    pub kind: AttemptKind,
    pub stream_id: u32,
    pub network_id: String,
    pub started_at: i64,
    pub write_waiting: bool,
    pub start_offset: Option<u64>,
    pub end: Option<u64>,
    pub network_received: u64,
    pub aborting: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Segment {
    pub start: u64,
    pub end: u64,
}

pub struct SchedulerState<'a> {
    pub blocks: &'a [HttpBlockState],
    pub streams: &'a [HttpStreamState],
    pub attempts: &'a HashMap<usize, Vec<AttemptView>>,
    pub avoid: &'a HashMap<usize, String>,
    pub hedges_used: &'a HashMap<usize, usize>,
    pub disk_behind: bool,
    pub segments: &'a HashMap<usize, Vec<Segment>>,
}

#[derive(Debug, Clone, Copy)]
pub struct SchedulerPolicy {
    pub hedge_after_ms: i64,
    pub max_hedges_per_block: usize,
    pub startup_ms: f64,
    pub min_split_bytes: Option<u64>,
}

pub struct Requester<'a> {
    pub id: u32,
    pub network_id: &'a str,
    pub speed_bytes_per_sec: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct Work {
    pub kind: AttemptKind,
    pub block_index: usize,
    pub start: Option<u64>,
    pub end: Option<u64>,
}

fn length_of(block: &HttpBlockState) -> Option<u64> {
    block.range_end.map(|end| end - block.range_start + 1)
}

pub fn part_end(
    block: &HttpBlockState,
    attempts: &[AttemptView],
    segments: &[Segment],
    from: u64,
) -> Option<u64> {
    let mut end = length_of(block)?;
    for attempt in attempts {
        if let Some(start) = attempt.start_offset
            && start > from
        {
            end = end.min(start);
        }
    }
    for seg in segments {
        if seg.start > from {
            end = end.min(seg.start);
        }
    }
    Some(end)
}

fn first_gap(block: &HttpBlockState, attempts: &[AttemptView], segments: &[Segment]) -> Option<Segment> {
    let length = length_of(block)?;
    let mut taken = Vec::with_capacity(1 + segments.len() + attempts.len());
    taken.push(Segment {
        start: 0,
        end: block.bytes_downloaded,
    });
    taken.extend_from_slice(segments);
    for attempt in attempts {
        let start = attempt.start_offset?;
        taken.push(Segment {
            start,
            end: attempt.end.unwrap_or(length),
        });
    }
    taken.sort_by_key(|s| s.start);
    let mut reach = 0u64;
    for part in &taken {
        if part.start > reach {
            break;
        }
        reach = reach.max(part.end);
    }
    if reach >= length {
        return None;
    }
    let next = taken.iter().find(|part| part.start > reach);
    Some(Segment {
        start: reach,
        end: next.map_or(length, |p| p.start),
    })
}

fn other_network_pending(streams: &[HttpStreamState], network_id: &str) -> bool {
    streams
        .iter()
        .any(|s| s.interface_id != network_id && s.status == HttpStreamStatus::Pending)
}

fn next_waiting_block<'a>(
    state: &SchedulerState<'a>,
    network_id: &str,
) -> Option<&'a HttpBlockState> {
    let other_free = other_network_pending(state.streams, network_id);
    state.blocks.iter().find(|block| {
        block.status == HttpBlockStatus::Pending
            && !(other_free && state.avoid.get(&block.index).map(String::as_str) == Some(network_id))
    })
}

fn next_gap(state: &SchedulerState<'_>, network_id: &str) -> Option<Work> {
    let other_free = other_network_pending(state.streams, network_id);
    for (&index, attempts) in state.attempts {
        let Some(block) = state.blocks.get(index) else {
            continue;
        };
        if block.index != index || block.status != HttpBlockStatus::Downloading {
            continue;
        }
        if other_free && state.avoid.get(&index).map(String::as_str) == Some(network_id) {
            continue;
        }
        if !attempts.iter().any(|a| a.kind == AttemptKind::Primary) {
            continue;
        }
        let segs = state.segments.get(&index).map(Vec::as_slice).unwrap_or(&[]);
        if let Some(gap) = first_gap(block, attempts, segs)
            && gap.start > block.bytes_downloaded
        {
            return Some(Work {
                kind: AttemptKind::Split,
                block_index: index,
                start: Some(gap.start),
                end: Some(gap.end),
            });
        }
    }
    None
}

fn next_split(state: &SchedulerState<'_>, who: &Requester<'_>, policy: &SchedulerPolicy) -> Option<Work> {
    let min = policy.min_split_bytes?;
    if state.disk_behind
        || state
            .blocks
            .iter()
            .any(|b| b.status == HttpBlockStatus::Pending)
    {
        return None;
    }

    let mut target: Option<Work> = None;
    let mut most = 2 * min - 1;
    for (&index, attempts) in state.attempts {
        let Some(block) = state.blocks.get(index) else {
            continue;
        };
        if block.index != index
            || block.range_end.is_none()
            || block.status != HttpBlockStatus::Downloading
        {
            continue;
        }
        if state.avoid.get(&index).map(String::as_str) == Some(who.network_id) {
            continue;
        }
        let raced = attempts.iter().any(|a| a.kind == AttemptKind::Hedge);
        for attempt in attempts {
            if attempt.aborting
                || attempt.write_waiting
                || (raced && attempt.kind != AttemptKind::Split)
            {
                continue;
            }
            let (Some(start_offset), Some(end)) = (attempt.start_offset, attempt.end) else {
                continue;
            };
            let reached = start_offset + attempt.network_received;
            if end <= reached {
                continue;
            }
            let left = end - reached;
            if left > most {
                most = left;
                target = Some(Work {
                    kind: AttemptKind::Split,
                    block_index: index,
                    start: Some(reached + left / 2),
                    end: Some(end),
                });
            }
        }
    }
    target
}

fn next_hedge_target(
    state: &SchedulerState<'_>,
    who: &Requester<'_>,
    now: i64,
    policy: &SchedulerPolicy,
) -> Option<usize> {
    if state.disk_behind
        || state
            .blocks
            .iter()
            .any(|b| b.status == HttpBlockStatus::Pending)
    {
        return None;
    }

    let speed_of = |stream_id: u32| -> f64 {
        state
            .streams
            .iter()
            .find(|s| s.id == stream_id)
            .map_or(0.0, |s| s.speed_bytes_per_sec)
    };

    let mut target: Option<usize> = None;
    let mut latest = 0.0f64;

    for (&index, attempts) in state.attempts {
        let Some(block) = state.blocks.get(index) else {
            continue;
        };
        let Some(range_end) = block.range_end else {
            continue;
        };
        if block.index != index || block.status != HttpBlockStatus::Downloading {
            continue;
        }
        if attempts.iter().any(|a| a.stream_id == who.id) {
            continue;
        }
        let racing: Vec<&AttemptView> = attempts
            .iter()
            .filter(|a| a.kind != AttemptKind::Split)
            .collect();
        let Some(primary) = racing.iter().find(|a| a.kind == AttemptKind::Primary) else {
            continue;
        };
        if *state.hedges_used.get(&index).unwrap_or(&0) >= policy.max_hedges_per_block {
            continue;
        }
        if state.avoid.get(&index).map(String::as_str) == Some(who.network_id) {
            continue;
        }
        if racing.iter().any(|a| now - a.started_at < policy.hedge_after_ms) {
            continue;
        }
        if racing.iter().any(|a| a.write_waiting) {
            continue;
        }
        let block_len = range_end - block.range_start + 1;
        let end = primary.end.unwrap_or(block_len);
        if end <= block.bytes_downloaded {
            continue;
        }
        let remaining = (end - block.bytes_downloaded) as f64;
        let eta = racing
            .iter()
            .map(|a| {
                let spd = speed_of(a.stream_id);
                if spd > 0.0 {
                    (remaining / spd) * 1000.0
                } else {
                    f64::INFINITY
                }
            })
            .fold(f64::INFINITY, f64::min);

        let worth_it = match who.speed_bytes_per_sec {
            Some(spd) if spd > 0.0 => eta >= 2.0 * (policy.startup_ms + (remaining / spd) * 1000.0),
            _ => eta >= policy.hedge_after_ms as f64,
        };
        if !worth_it {
            continue;
        }

        let holders: HashSet<&str> = racing.iter().map(|a| a.network_id.as_str()).collect();
        let other_free = state.streams.iter().any(|s| {
            !holders.contains(s.interface_id.as_str())
                && s.status == HttpStreamStatus::Pending
                && state.avoid.get(&index).map(String::as_str) != Some(s.interface_id.as_str())
        });
        if holders.contains(who.network_id) && other_free {
            continue;
        }
        if eta > latest {
            target = Some(index);
            latest = eta;
        }
    }

    target
}

pub fn pick_work(
    state: &SchedulerState<'_>,
    who: &Requester<'_>,
    now: i64,
    policy: &SchedulerPolicy,
) -> Option<Work> {
    if let Some(block) = next_waiting_block(state, who.network_id) {
        return Some(Work {
            kind: AttemptKind::Primary,
            block_index: block.index,
            start: None,
            end: None,
        });
    }
    if let Some(gap) = next_gap(state, who.network_id) {
        return Some(gap);
    }
    if let Some(index) = next_hedge_target(state, who, now, policy) {
        return Some(Work {
            kind: AttemptKind::Hedge,
            block_index: index,
            start: None,
            end: None,
        });
    }
    next_split(state, who, policy)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_block(index: usize, status: HttpBlockStatus) -> HttpBlockState {
        HttpBlockState {
            index,
            range_start: (index as u64) * 1_048_576,
            range_end: Some((index as u64 + 1) * 1_048_576 - 1),
            interface_id: None,
            bytes_downloaded: 0,
            bytes_by_interface: HashMap::new(),
            status,
        }
    }

    #[test]
    fn picks_waiting_block_avoiding_failed_network_when_other_free() {
        let blocks = vec![mk_block(0, HttpBlockStatus::Pending), mk_block(1, HttpBlockStatus::Pending)];
        let streams = vec![
            HttpStreamState {
                id: 1,
                interface_id: "wifi".into(),
                range_start: 0,
                range_end: None,
                bytes_downloaded: 0,
                speed_bytes_per_sec: 0.0,
                status: HttpStreamStatus::Pending,
                current_block_index: None,
                hedge: None,
                split: None,
            },
            HttpStreamState {
                id: 2,
                interface_id: "usb".into(),
                range_start: 0,
                range_end: None,
                bytes_downloaded: 0,
                speed_bytes_per_sec: 0.0,
                status: HttpStreamStatus::Pending,
                current_block_index: None,
                hedge: None,
                split: None,
            },
        ];
        let mut avoid = HashMap::new();
        avoid.insert(0, "wifi".into());
        let attempts = HashMap::new();
        let hedges = HashMap::new();
        let segments = HashMap::new();
        let state = SchedulerState {
            blocks: &blocks,
            streams: &streams,
            attempts: &attempts,
            avoid: &avoid,
            hedges_used: &hedges,
            disk_behind: false,
            segments: &segments,
        };
        let work = pick_work(
            &state,
            &Requester {
                id: 1,
                network_id: "wifi",
                speed_bytes_per_sec: None,
            },
            1000,
            &SchedulerPolicy {
                hedge_after_ms: 4000,
                max_hedges_per_block: 2,
                startup_ms: 1000.0,
                min_split_bytes: Some(262_144),
            },
        )
        .unwrap();
        assert_eq!(work.kind, AttemptKind::Primary);
        assert_eq!(work.block_index, 1);
    }
}
