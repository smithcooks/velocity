use crate::download::paths::{ensure_directory, path_exists, staging_path_for, truncate_to_bytes};
use crate::error::{VResult, VelocityError};
use crate::types::{
    DownloadUnitState, FinishedDownload, HttpBlockState, HttpBlockStatus, NzbSegmentState,
    NzbSegmentStatus, TorrentPieceState, TorrentPieceStatus,
};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Compact checkpoint representation: stores only non-zero entries as `(index, bytes)` per network
/// and compresses with gzip so even 50,000-block downloads take only a few KB on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedBlocks {
    pub sparse_progress: HashMap<String, Vec<(usize, u64)>>,
    pub complete: bool,
}

impl SavedBlocks {
    pub fn from_http(blocks: &[HttpBlockState]) -> Self {
        let mut sparse_progress: HashMap<String, Vec<(usize, u64)>> = HashMap::new();
        for b in blocks {
            for (net, &bytes) in &b.bytes_by_interface {
                if bytes > 0 {
                    sparse_progress.entry(net.clone()).or_default().push((b.index, bytes));
                }
            }
        }
        Self {
            sparse_progress,
            complete: blocks.iter().all(|b| b.status == HttpBlockStatus::Completed),
        }
    }

    pub fn from_torrent(pieces: &[TorrentPieceState]) -> Self {
        let mut sparse_progress: HashMap<String, Vec<(usize, u64)>> = HashMap::new();
        for p in pieces {
            for (net, &bytes) in &p.bytes_by_interface {
                if bytes > 0 {
                    sparse_progress.entry(net.clone()).or_default().push((p.index, bytes));
                }
            }
        }
        Self {
            sparse_progress,
            complete: pieces
                .iter()
                .all(|p| p.status == TorrentPieceStatus::Completed || p.status == TorrentPieceStatus::Skipped),
        }
    }

    pub fn from_nzb(segments: &[NzbSegmentState]) -> Self {
        let mut sparse_progress: HashMap<String, Vec<(usize, u64)>> = HashMap::new();
        for s in segments {
            for (net, &bytes) in &s.bytes_by_interface {
                if bytes > 0 {
                    sparse_progress.entry(net.clone()).or_default().push((s.index, bytes));
                }
            }
        }
        Self {
            sparse_progress,
            complete: segments
                .iter()
                .all(|s| s.status == NzbSegmentStatus::Completed || s.status == NzbSegmentStatus::Missing),
        }
    }

    pub fn restore_http(
        &self,
        total_bytes: u64,
        block_size_bytes: u64,
        total_blocks: usize,
    ) -> Option<Vec<HttpBlockState>> {
        let expected = if total_bytes > 0 && block_size_bytes > 0 {
            total_bytes.div_ceil(block_size_bytes) as usize
        } else {
            1
        };
        if expected != total_blocks {
            return None;
        }
        let mut blocks = crate::download::plan::plan_blocks(total_bytes, block_size_bytes);
        for (net, pairs) in &self.sparse_progress {
            for &(idx, bytes) in pairs {
                let Some(b) = blocks.get_mut(idx) else {
                    return Some(crate::download::plan::plan_blocks(total_bytes, block_size_bytes));
                };
                if bytes == 0 {
                    continue;
                }
                b.bytes_by_interface.insert(net.clone(), bytes);
                b.bytes_downloaded += bytes;
            }
        }
        for b in &mut blocks {
            let len = b.range_end.map(|end| end - b.range_start + 1);
            if let Some(l) = len
                && b.bytes_downloaded > l
            {
                return Some(crate::download::plan::plan_blocks(total_bytes, block_size_bytes));
            }
            if self.complete || len.is_some_and(|l| b.bytes_downloaded == l) {
                b.status = HttpBlockStatus::Completed;
            }
        }
        Some(blocks)
    }

    pub fn restore_pieces(
        &self,
        total_bytes: u64,
        piece_length: u64,
        total_pieces: usize,
    ) -> Option<Vec<TorrentPieceState>> {
        if piece_length == 0 || (total_bytes > 0 && total_bytes.div_ceil(piece_length) as usize != total_pieces) {
            return None;
        }
        let mut pieces = crate::download::plan::plan_pieces(total_bytes, piece_length);
        for (net, pairs) in &self.sparse_progress {
            for &(idx, bytes) in pairs {
                let Some(p) = pieces.get_mut(idx) else {
                    return Some(crate::download::plan::plan_pieces(total_bytes, piece_length));
                };
                if bytes == 0 {
                    continue;
                }
                p.bytes_by_interface.insert(net.clone(), bytes);
                p.bytes_downloaded += bytes;
            }
        }
        for p in &mut pieces {
            let len = p.range_end.map_or(0, |end| end - p.range_start + 1);
            if p.bytes_downloaded > len {
                return Some(crate::download::plan::plan_pieces(total_bytes, piece_length));
            }
            if self.complete || p.bytes_downloaded == len {
                p.status = TorrentPieceStatus::Completed;
            }
        }
        Some(pieces)
    }

    pub fn restore_segments(
        &self,
        mut planned: Vec<NzbSegmentState>,
        total_bytes: u64,
        total_blocks: usize,
        missing: &[usize],
    ) -> Option<Vec<NzbSegmentState>> {
        let sum: u64 = planned
            .iter()
            .map(|s| s.range_end.map_or(0, |e| e - s.range_start + 1))
            .sum();
        if planned.len() != total_blocks || sum != total_bytes {
            return None;
        }
        for (net, pairs) in &self.sparse_progress {
            for &(idx, bytes) in pairs {
                if let Some(seg) = planned.get_mut(idx)
                    && bytes > 0
                {
                    seg.bytes_by_interface.insert(net.clone(), bytes);
                    seg.bytes_downloaded += bytes;
                }
            }
        }
        for seg in &mut planned {
            let len = seg.range_end.map_or(0, |e| e - seg.range_start + 1);
            if seg.bytes_downloaded == len {
                seg.status = NzbSegmentStatus::Completed;
            } else {
                seg.bytes_downloaded = 0;
                seg.bytes_by_interface.clear();
            }
        }
        for &idx in missing {
            if let Some(seg) = planned.get_mut(idx)
                && seg.status == NzbSegmentStatus::Pending
            {
                seg.status = NzbSegmentStatus::Missing;
            }
        }
        Some(planned)
    }
}

pub fn save_units(units: &[DownloadUnitState]) -> SavedBlocks {
    let mut sparse_progress: HashMap<String, Vec<(usize, u64)>> = HashMap::new();
    let mut all_done = true;
    for unit in units {
        match unit {
            DownloadUnitState::Http(b) => {
                if b.status != HttpBlockStatus::Completed {
                    all_done = false;
                }
                for (net, &bytes) in &b.bytes_by_interface {
                    if bytes > 0 {
                        sparse_progress.entry(net.clone()).or_default().push((b.index, bytes));
                    }
                }
            }
            DownloadUnitState::Torrent(p) => {
                if p.status != TorrentPieceStatus::Completed && p.status != TorrentPieceStatus::Skipped {
                    all_done = false;
                }
                for (net, &bytes) in &p.bytes_by_interface {
                    if bytes > 0 {
                        sparse_progress.entry(net.clone()).or_default().push((p.index, bytes));
                    }
                }
            }
            DownloadUnitState::Nzb(s) => {
                if s.status != NzbSegmentStatus::Completed && s.status != NzbSegmentStatus::Missing {
                    all_done = false;
                }
                for (net, &bytes) in &s.bytes_by_interface {
                    if bytes > 0 {
                        sparse_progress.entry(net.clone()).or_default().push((s.index, bytes));
                    }
                }
            }
        }
    }
    SavedBlocks {
        sparse_progress,
        complete: all_done,
    }
}

/// Atomic gzip-compressed JSON write (much smaller on disk than plain JSON).
pub fn write_compressed_json<T: Serialize>(path: &Path, value: &T) -> VResult<()> {
    if let Some(parent) = path.parent() {
        ensure_directory(parent)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let file = File::create(&tmp)?;
        let mut encoder = GzEncoder::new(file, Compression::fast());
        serde_json::to_writer(&mut encoder, value)?;
        let file = encoder.finish()?;
        file.sync_all()?;
    }
    rename_with_retry(&tmp, path)?;
    Ok(())
}

pub fn read_compressed_json<T: for<'de> Deserialize<'de>>(path: &Path) -> VResult<Option<T>> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if bytes.starts_with(&[0x1f, 0x8b]) {
        let mut decoder = GzDecoder::new(&bytes[..]);
        let mut json = Vec::new();
        decoder.read_to_end(&mut json)?;
        Ok(Some(serde_json::from_slice(&json)?))
    } else {
        Ok(Some(serde_json::from_slice(&bytes)?))
    }
}

pub fn write_atomic_json<T: Serialize>(path: &Path, value: &T) -> VResult<()> {
    if let Some(parent) = path.parent() {
        ensure_directory(parent)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let mut file = File::create(&tmp)?;
        serde_json::to_writer(&mut file, value)?;
        file.sync_all()?;
    }
    rename_with_retry(&tmp, path)?;
    Ok(())
}

pub fn read_json_file<T: for<'de> Deserialize<'de>>(path: &Path) -> VResult<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub fn rename_with_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    for attempt in 0..8 {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err)
                if cfg!(windows)
                    && matches!(
                        err.kind(),
                        ErrorKind::PermissionDenied | ErrorKind::AlreadyExists
                    )
                    && attempt < 7 =>
            {
                if err.kind() == ErrorKind::AlreadyExists {
                    let _ = fs::remove_file(to);
                }
                std::thread::sleep(std::time::Duration::from_millis(25 * (attempt as u64 + 1)));
            }
            Err(err) => return Err(err),
        }
    }
    fs::rename(from, to)
}

#[derive(Debug, Clone)]
pub struct DownloadFile {
    pub path: PathBuf,
}

impl DownloadFile {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn write_at(&self, offset: u64, data: &[u8]) -> VResult<()> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;
        Ok(())
    }

    pub fn read_at(&self, offset: u64, length: usize) -> VResult<Vec<u8>> {
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; length];
        let mut total = 0;
        while total < length {
            let n = file.read(&mut buf[total..])?;
            if n == 0 {
                break;
            }
            total += n;
        }
        buf.truncate(total);
        Ok(buf)
    }

    pub fn sync(&self) -> VResult<()> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)?;
        file.sync_all()?;
        Ok(())
    }

    pub fn size(&self) -> VResult<u64> {
        Ok(fs::metadata(&self.path)?.len())
    }

    pub fn publish(
        &self,
        destination_path: &Path,
        expected_bytes: u64,
        mut before_attempt: impl FnMut(&Path) -> VResult<()>,
    ) -> VResult<PathBuf> {
        if expected_bytes > 0 && self.size()? != expected_bytes {
            return Err(VelocityError::Message(
                "Download file size does not match the expected size".into(),
            ));
        }
        self.sync()?;
        let ext = destination_path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| format!(".{e}"))
            .unwrap_or_default();
        let stem = destination_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("download");
        let dir = destination_path
            .parent()
            .unwrap_or_else(|| Path::new("."));

        for index in 0..10_000 {
            let suffix = if index == 0 {
                String::new()
            } else {
                format!(" ({index})")
            };
            if suffix.len() + ext.len() >= 255 {
                return Err(VelocityError::Message(
                    "The file extension is too long".into(),
                ));
            }
            let max_stem = 255usize.saturating_sub(suffix.len() + ext.len());
            let truncated = truncate_to_bytes(stem, max_stem);
            let candidate = dir.join(format!("{truncated}{suffix}{ext}"));
            if candidate != destination_path && path_exists(&staging_path_for(&candidate)) {
                continue;
            }
            before_attempt(&candidate)?;
            if path_exists(&candidate) {
                continue;
            }
            match fs::rename(&self.path, &candidate) {
                Ok(()) => return Ok(candidate),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Err(VelocityError::Message(
            "Could not find an unused file name for this download".into(),
        ))
    }

    pub fn discard(&self) -> VResult<()> {
        match fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

const MAX_HISTORY_ENTRIES: usize = 500;

pub fn history_path(app_data_dir: &Path) -> PathBuf {
    app_data_dir.join("history.json.gz")
}

pub fn list_history(app_data_dir: &Path) -> Vec<FinishedDownload> {
    let entries: Vec<FinishedDownload> = read_compressed_json(&history_path(app_data_dir))
        .ok()
        .flatten()
        .unwrap_or_default();
    entries
        .into_iter()
        .map(|mut entry| {
            let dest = match &entry.header {
                crate::types::DownloadStateHeader::Http(h) => &h.destination_path,
                crate::types::DownloadStateHeader::Torrent(h) => &h.destination_path,
                crate::types::DownloadStateHeader::Telegram(h) => &h.destination_path,
                crate::types::DownloadStateHeader::Nzb(h) => &h.destination_path,
            };
            entry.missing = Some(!Path::new(dest).exists());
            entry
        })
        .collect()
}

pub fn find_in_history(app_data_dir: &Path, id: &str) -> Option<FinishedDownload> {
    list_history(app_data_dir).into_iter().find(|entry| {
        let entry_id = match &entry.header {
            crate::types::DownloadStateHeader::Http(h) => &h.id,
            crate::types::DownloadStateHeader::Torrent(h) => &h.id,
            crate::types::DownloadStateHeader::Telegram(h) => &h.id,
            crate::types::DownloadStateHeader::Nzb(h) => &h.id,
        };
        entry_id == id
    })
}

pub fn add_to_history(app_data_dir: &Path, mut entry: FinishedDownload) -> VResult<()> {
    entry.missing = None;
    let entry_id = match &entry.header {
        crate::types::DownloadStateHeader::Http(h) => h.id.clone(),
        crate::types::DownloadStateHeader::Torrent(h) => h.id.clone(),
        crate::types::DownloadStateHeader::Telegram(h) => h.id.clone(),
        crate::types::DownloadStateHeader::Nzb(h) => h.id.clone(),
    };
    let path = history_path(app_data_dir);
    let mut entries: Vec<FinishedDownload> = read_compressed_json(&path)?.unwrap_or_default();
    entries.retain(|other| {
        let oid = match &other.header {
            crate::types::DownloadStateHeader::Http(h) => &h.id,
            crate::types::DownloadStateHeader::Torrent(h) => &h.id,
            crate::types::DownloadStateHeader::Telegram(h) => &h.id,
            crate::types::DownloadStateHeader::Nzb(h) => &h.id,
        };
        *oid != entry_id
    });
    entries.insert(0, entry);
    entries.truncate(MAX_HISTORY_ENTRIES);
    write_compressed_json(&path, &entries)
}

pub fn remove_from_history(app_data_dir: &Path, ids: Option<&[String]>) -> VResult<()> {
    let path = history_path(app_data_dir);
    let mut entries: Vec<FinishedDownload> = read_compressed_json(&path)?.unwrap_or_default();
    if let Some(ids) = ids {
        entries.retain(|other| {
            let oid = match &other.header {
                crate::types::DownloadStateHeader::Http(h) => &h.id,
                crate::types::DownloadStateHeader::Torrent(h) => &h.id,
                crate::types::DownloadStateHeader::Telegram(h) => &h.id,
                crate::types::DownloadStateHeader::Nzb(h) => &h.id,
            };
            !ids.contains(oid)
        });
    } else {
        entries.clear();
    }
    write_compressed_json(&path, &entries)
}
