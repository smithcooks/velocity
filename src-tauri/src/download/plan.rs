use crate::types::{HttpBlockState, HttpBlockStatus, TorrentPieceState, TorrentPieceStatus};
use std::collections::HashMap;
use std::hash::Hash;

const MIB: u64 = 1024 * 1024;
pub const DEFAULT_MAX_BLOCK_BYTES: u64 = 8 * MIB;
pub const MIN_BLOCK_BYTES: u64 = MIB;
pub const START_STREAMS_PER_NETWORK: usize = 8;
pub const MAX_STREAMS_PER_NETWORK: usize = 32;
const BLOCKS_PER_STREAM: u64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadPlan {
    pub block_size_bytes: u64,
    pub block_count: usize,
}

pub struct PlanRequest {
    pub total_bytes: u64,
    pub splittable: bool,
    pub network_count: usize,
    pub max_block_bytes: Option<u64>,
}

pub fn interleave<T, K: Eq + Hash>(items: Vec<T>, mut group_of: impl FnMut(&T) -> K) -> Vec<T> {
    let mut keys: Vec<K> = Vec::new();
    let mut lanes: Vec<Vec<T>> = Vec::new();
    for item in items {
        let key = group_of(&item);
        if let Some(idx) = keys.iter().position(|k| *k == key) {
            lanes[idx].push(item);
        } else {
            keys.push(key);
            lanes.push(vec![item]);
        }
    }
    let total: usize = lanes.iter().map(Vec::len).sum();
    let mut iters: Vec<_> = lanes.into_iter().map(Vec::into_iter).collect();
    let mut out = Vec::with_capacity(total);
    while out.len() < total {
        for iter in &mut iters {
            if let Some(item) = iter.next() {
                out.push(item);
            }
        }
    }
    out
}

pub fn plan_download(req: &PlanRequest) -> DownloadPlan {
    let network_count = req.network_count.max(1) as u64;
    if !req.splittable || req.total_bytes == 0 {
        return DownloadPlan {
            block_size_bytes: req.total_bytes,
            block_count: 1,
        };
    }
    let max_block_bytes = req.max_block_bytes.unwrap_or(DEFAULT_MAX_BLOCK_BYTES);
    let target_blocks = network_count * (MAX_STREAMS_PER_NETWORK as u64) * BLOCKS_PER_STREAM;
    let raw = req.total_bytes.div_ceil(target_blocks);
    let block_size_bytes = raw.clamp(MIN_BLOCK_BYTES.min(max_block_bytes), max_block_bytes);
    let block_count = req.total_bytes.div_ceil(block_size_bytes) as usize;
    DownloadPlan {
        block_size_bytes,
        block_count,
    }
}

pub fn starting_streams(waiting: usize, network_count: usize, requested: Option<usize>) -> usize {
    let req = requested.unwrap_or(START_STREAMS_PER_NETWORK);
    let per_network = waiting.div_ceil(network_count.max(1));
    req.clamp(1, MAX_STREAMS_PER_NETWORK).min(per_network).max(1)
}

pub fn plan_blocks(total_bytes: u64, block_size_bytes: u64) -> Vec<HttpBlockState> {
    if total_bytes == 0 || block_size_bytes == 0 {
        return vec![HttpBlockState {
            index: 0,
            range_start: 0,
            range_end: None,
            interface_id: None,
            bytes_downloaded: 0,
            bytes_by_interface: HashMap::new(),
            status: HttpBlockStatus::Pending,
        }];
    }
    let count = total_bytes.div_ceil(block_size_bytes) as usize;
    (0..count)
        .map(|index| {
            let range_start = (index as u64) * block_size_bytes;
            let range_end = (range_start + block_size_bytes).min(total_bytes) - 1;
            HttpBlockState {
                index,
                range_start,
                range_end: Some(range_end),
                interface_id: None,
                bytes_downloaded: 0,
                bytes_by_interface: HashMap::new(),
                status: HttpBlockStatus::Pending,
            }
        })
        .collect()
}

pub fn plan_pieces(total_bytes: u64, piece_length: u64) -> Vec<TorrentPieceState> {
    if total_bytes == 0 || piece_length == 0 {
        return Vec::new();
    }
    let count = total_bytes.div_ceil(piece_length) as usize;
    (0..count)
        .map(|index| {
            let range_start = (index as u64) * piece_length;
            let range_end = (range_start + piece_length).min(total_bytes) - 1;
            TorrentPieceState {
                index,
                range_start,
                range_end: Some(range_end),
                interface_id: None,
                bytes_downloaded: 0,
                bytes_by_interface: HashMap::new(),
                status: TorrentPieceStatus::Pending,
                provisional_bytes: 0,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleave_balances_lanes() {
        let out = interleave(vec!["a1", "a2", "a3", "b1", "b2", "c1"], |s| &s[..1]);
        assert_eq!(out, vec!["a1", "b1", "c1", "a2", "b2", "a3"]);
    }

    #[test]
    fn plan_download_sizes_blocks_within_bounds() {
        let p = plan_download(&PlanRequest {
            total_bytes: 10 * 1024 * 1024,
            splittable: true,
            network_count: 2,
            max_block_bytes: None,
        });
        assert_eq!(p.block_size_bytes, MIN_BLOCK_BYTES);
        assert_eq!(p.block_count, 10);

        let large = plan_download(&PlanRequest {
            total_bytes: 4 * 1024 * 1024 * 1024,
            splittable: true,
            network_count: 2,
            max_block_bytes: None,
        });
        assert_eq!(large.block_size_bytes, DEFAULT_MAX_BLOCK_BYTES);
        assert_eq!(large.block_count, 512);
    }

    #[test]
    fn plan_blocks_unknown_size_produces_open_ended_block() {
        let blocks = plan_blocks(0, 0);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].range_end, None);
    }
}
