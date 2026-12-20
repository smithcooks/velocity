use crate::types::{HttpBlockState, HttpBlockStatus, NzbSegmentState, NzbSegmentStatus};
use std::collections::HashMap;

pub trait BlockUnit {
    fn range_start(&self) -> u64;
    fn range_end(&self) -> Option<u64>;
    fn bytes_downloaded(&self) -> u64;
    fn set_bytes_downloaded(&mut self, bytes: u64);
    fn bytes_by_interface_mut(&mut self) -> &mut HashMap<String, u64>;
    fn bytes_by_interface(&self) -> &HashMap<String, u64>;
}

impl BlockUnit for HttpBlockState {
    fn range_start(&self) -> u64 {
        self.range_start
    }
    fn range_end(&self) -> Option<u64> {
        self.range_end
    }
    fn bytes_downloaded(&self) -> u64 {
        self.bytes_downloaded
    }
    fn set_bytes_downloaded(&mut self, bytes: u64) {
        self.bytes_downloaded = bytes;
    }
    fn bytes_by_interface_mut(&mut self) -> &mut HashMap<String, u64> {
        &mut self.bytes_by_interface
    }
    fn bytes_by_interface(&self) -> &HashMap<String, u64> {
        &self.bytes_by_interface
    }
}

impl BlockUnit for NzbSegmentState {
    fn range_start(&self) -> u64 {
        self.range_start
    }
    fn range_end(&self) -> Option<u64> {
        self.range_end
    }
    fn bytes_downloaded(&self) -> u64 {
        self.bytes_downloaded
    }
    fn set_bytes_downloaded(&mut self, bytes: u64) {
        self.bytes_downloaded = bytes;
    }
    fn bytes_by_interface_mut(&mut self) -> &mut HashMap<String, u64> {
        &mut self.bytes_by_interface
    }
    fn bytes_by_interface(&self) -> &HashMap<String, u64> {
        &self.bytes_by_interface
    }
}

fn credit<B: BlockUnit>(block: &mut B, network_id: &str, bytes: u64) {
    if bytes == 0 {
        return;
    }
    *block
        .bytes_by_interface_mut()
        .entry(network_id.to_string())
        .or_insert(0) += bytes;
}

fn trim<B: BlockUnit>(block: &mut B, keep_bytes: u64, blamed: Option<&str>) {
    let attributed: u64 = block.bytes_by_interface().values().sum();
    if attributed <= keep_bytes {
        return;
    }
    let mut excess = attributed - keep_bytes;
    let mut keys: Vec<String> = block.bytes_by_interface().keys().cloned().collect();
    keys.sort_by(|a, b| match (blamed == Some(a.as_str()), blamed == Some(b.as_str())) {
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        _ => a.cmp(b),
    });

    let map = block.bytes_by_interface_mut();
    for network_id in keys {
        if excess == 0 {
            break;
        }
        let current = *map.get(&network_id).unwrap_or(&0);
        let taken = current.min(excess);
        let remaining = current - taken;
        excess -= taken;
        if remaining > 0 {
            map.insert(network_id, remaining);
        } else {
            map.remove(&network_id);
        }
    }
}

pub fn advance_block<B: BlockUnit>(block: &mut B, network_id: &str, position: u64) -> u64 {
    let next = match block.range_end() {
        Some(end) => position.min(end - block.range_start() + 1),
        None => position,
    };
    let current = block.bytes_downloaded();
    if next <= current {
        return 0;
    }
    let gained = next - current;
    block.set_bytes_downloaded(next);
    credit(block, network_id, gained);
    gained
}

pub fn retract_block<B: BlockUnit>(block: &mut B, position: u64, blamed: Option<&str>) -> u64 {
    let current = block.bytes_downloaded();
    if current <= position {
        return 0;
    }
    let removed = current - position;
    trim(block, position, blamed);
    block.set_bytes_downloaded(position);
    removed
}

fn reset_block(block: &mut HttpBlockState) {
    block.status = HttpBlockStatus::Pending;
    block.bytes_downloaded = 0;
    block.bytes_by_interface.clear();
    block.interface_id = None;
}

pub fn rewind_blocks(blocks: &mut [HttpBlockState], completed_count: usize) -> usize {
    let mut reset = 0;
    for block in blocks.iter_mut() {
        if block.status != HttpBlockStatus::Completed
            && (block.bytes_downloaded > 0 || block.status == HttpBlockStatus::Downloading)
        {
            reset_block(block);
            reset += 1;
        }
    }
    let mut remaining = completed_count;
    for block in blocks.iter_mut().rev() {
        if remaining == 0 {
            break;
        }
        if block.status != HttpBlockStatus::Completed {
            continue;
        }
        reset_block(block);
        reset += 1;
        remaining -= 1;
    }
    reset
}

pub fn unit_is_complete(status: HttpBlockStatus) -> bool {
    status == HttpBlockStatus::Completed
}

pub fn nzb_is_done(status: NzbSegmentStatus) -> bool {
    matches!(status, NzbSegmentStatus::Completed | NzbSegmentStatus::Missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_block(start: u64, end: u64) -> HttpBlockState {
        HttpBlockState {
            index: 0,
            range_start: start,
            range_end: Some(end),
            interface_id: None,
            bytes_downloaded: 0,
            bytes_by_interface: HashMap::new(),
            status: HttpBlockStatus::Pending,
        }
    }

    #[test]
    fn advance_and_retract_preserve_sum_invariant() {
        let mut b = mk_block(0, 999);
        assert_eq!(advance_block(&mut b, "wifi", 400), 400);
        assert_eq!(advance_block(&mut b, "usb", 900), 500);
        assert_eq!(b.bytes_by_interface.get("wifi"), Some(&400));
        assert_eq!(b.bytes_by_interface.get("usb"), Some(&500));

        assert_eq!(retract_block(&mut b, 500, Some("usb")), 400);
        assert_eq!(b.bytes_downloaded, 500);
        assert_eq!(b.bytes_by_interface.get("wifi"), Some(&400));
        assert_eq!(b.bytes_by_interface.get("usb"), Some(&100));
    }
}
