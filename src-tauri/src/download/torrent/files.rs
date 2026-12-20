use crate::error::{VResult, VelocityError};
use crate::types::TorrentFileInfo;
use std::collections::HashSet;

pub fn chosen_files(requested: Option<&[usize]>, count: usize) -> VResult<Option<HashSet<usize>>> {
    let Some(req) = requested else {
        return Ok(None);
    };
    let mut chosen = HashSet::new();
    for &index in req {
        if index >= count {
            return Err(VelocityError::Message(
                "A file chosen for this torrent isn’t in it".into(),
            ));
        }
        chosen.insert(index);
    }
    if chosen.is_empty() {
        return Err(VelocityError::Message(
            "Choose at least one file to download".into(),
        ));
    }
    Ok(if chosen.len() == count {
        None
    } else {
        Some(chosen)
    })
}

fn file_spans(files: &[TorrentFileInfo], piece_length: u64) -> Vec<Option<(usize, usize)>> {
    let mut offset = 0u64;
    files
        .iter()
        .map(|f| {
            let span = if f.length > 0 && piece_length > 0 {
                let first = (offset / piece_length) as usize;
                let last = ((offset + f.length - 1) / piece_length) as usize;
                Some((first, last))
            } else {
                None
            };
            offset += f.length;
            span
        })
        .collect()
}

pub fn wanted_pieces(
    files: &[TorrentFileInfo],
    piece_length: u64,
    chosen: &HashSet<usize>,
) -> Vec<bool> {
    let total: u64 = files.iter().map(|f| f.length).sum();
    if total == 0 || piece_length == 0 {
        return Vec::new();
    }
    let mut wanted = vec![false; total.div_ceil(piece_length) as usize];
    for (index, span) in file_spans(files, piece_length).into_iter().enumerate() {
        if let Some((first, last)) = span
            && chosen.contains(&index)
        {
            for piece in first..=last {
                if piece < wanted.len() {
                    wanted[piece] = true;
                }
            }
        }
    }
    wanted
}

pub fn finished_files(
    files: &[TorrentFileInfo],
    piece_length: u64,
    completed: &[bool],
) -> HashSet<usize> {
    let mut finished = HashSet::new();
    for (index, span) in file_spans(files, piece_length).into_iter().enumerate() {
        let done = match span {
            None => true,
            Some((first, last)) => (first..=last).all(|p| completed.get(p).copied().unwrap_or(false)),
        };
        if done {
            finished.insert(index);
        }
    }
    finished
}
