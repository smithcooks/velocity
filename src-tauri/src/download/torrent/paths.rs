use crate::download::paths::truncate_to_bytes;
use crate::error::{VResult, VelocityError};
use crate::types::TorrentFileInfo;
use std::collections::{HashMap, HashSet};
use std::path::Path;

const MAX_NAME_BYTES: usize = 255;
const MAX_EXTENSION_BYTES: usize = 32;

fn strip_from_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .filter(|&c| {
            !matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') && (c as u32) >= 0x20
        })
        .collect();
    if cleaned.is_empty() {
        "_".to_string()
    } else {
        cleaned
    }
}

fn clean_windows_component(name: &str) -> String {
    name.chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') || (c as u32) < 0x20 {
                '_'
            } else {
                c
            }
        })
        .collect()
}

fn is_windows_reserved(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let head = lower.split('.').next().unwrap_or("");
    matches!(
        head,
        "con" | "prn" | "aux" | "nul"
            | "com0" | "com1" | "com2" | "com3" | "com4" | "com5" | "com6" | "com7" | "com8" | "com9"
            | "lpt0" | "lpt1" | "lpt2" | "lpt3" | "lpt4" | "lpt5" | "lpt6" | "lpt7" | "lpt8" | "lpt9"
    )
}

fn shortened(name: &str, is_file: bool, suffix: &str) -> String {
    let trim_end = |s: &str| -> String {
        if cfg!(windows) {
            s.trim_end_matches(['.', ' ']).to_string()
        } else {
            s.to_string()
        }
    };
    let whole = {
        let t = trim_end(name);
        if t.is_empty() { "_".into() } else { t }
    };
    let ext = if is_file {
        whole
            .rfind('.')
            .filter(|&d| d > 0 && whole.len() - d <= MAX_EXTENSION_BYTES)
            .map(|d| &whole[d..])
            .unwrap_or("")
    } else {
        ""
    };
    let stem = &whole[..whole.len() - ext.len()];
    let max_stem = MAX_NAME_BYTES.saturating_sub(suffix.len() + ext.len());
    let combined = format!("{}{}{}", truncate_to_bytes(stem, max_stem), suffix, ext);
    let out = trim_end(&combined);
    if out.is_empty() { "_".into() } else { out }
}

fn saveable(name: &str, is_file: bool) -> String {
    let fixed = if cfg!(windows) {
        clean_windows_component(name)
    } else {
        name.to_string()
    };
    let mut fixed = shortened(&fixed, is_file, "");
    if cfg!(windows) && is_windows_reserved(&fixed) {
        fixed = shortened(&format!("_{fixed}"), is_file, "");
    }
    fixed
}

fn key(name: &str) -> String {
    name.to_lowercase()
}

fn refuse_collisions(paths: &[Vec<String>]) -> VResult<()> {
    let keys: Vec<String> = paths.iter().map(|segs| key(&segs.join("/"))).collect();
    let taken: HashSet<&String> = keys.iter().collect();
    if taken.len() != keys.len() {
        return Err(VelocityError::Message(
            "Two files in this torrent would be saved as the same file".into(),
        ));
    }
    for segs in paths {
        for end in 1..segs.len() {
            if taken.contains(&key(&segs[..end].join("/"))) {
                return Err(VelocityError::Message(
                    "A file in this torrent has the same name as a folder in it".into(),
                ));
            }
        }
    }
    Ok(())
}

pub fn safe_torrent_paths(files: &[TorrentFileInfo]) -> VResult<Vec<TorrentFileInfo>> {
    if files.is_empty() {
        return Err(VelocityError::Message("This torrent has no files".into()));
    }
    let mut checked: Vec<Vec<String>> = Vec::with_capacity(files.len());
    for f in files {
        let raw_parts: Vec<&str> = f
            .path
            .split(['/', '\\'])
            .filter(|s| !s.is_empty() && *s != ".")
            .collect();
        if raw_parts.is_empty() || raw_parts.contains(&"..") {
            return Err(VelocityError::Message(format!(
                "This torrent has a file Velocity can't save safely: {}",
                f.path
            )));
        }
        let mut segs: Vec<String> = raw_parts
            .iter()
            .enumerate()
            .map(|(i, s)| {
                if i + 1 == raw_parts.len() {
                    strip_from_filename(s)
                } else {
                    (*s).to_string()
                }
            })
            .collect();
        if segs.is_empty() {
            segs.push("_".into());
        }
        checked.push(segs);
    }

    refuse_collisions(&checked)?;

    let depth = checked.iter().map(Vec::len).max().unwrap_or(0);
    let mut saved: Vec<Vec<String>> = vec![Vec::new(); checked.len()];
    let mut renamed: HashMap<String, String> = HashMap::new();
    let mut used: HashMap<String, HashSet<String>> = HashMap::new();

    for level in 0..depth {
        struct Entry {
            original: String,
            name: String,
            is_file: bool,
            parent: String,
            save_as: String,
        }
        let mut order: Vec<Entry> = Vec::new();
        let mut seen_orig: HashSet<String> = HashSet::new();
        for (idx, segs) in checked.iter().enumerate() {
            if level >= segs.len() {
                continue;
            }
            let original = segs[..=level].join("/");
            if !seen_orig.insert(original.clone()) {
                continue;
            }
            let name = segs[level].clone();
            let is_file = level == segs.len() - 1;
            let parent = saved[idx].join("/");
            let save_as = saveable(&name, is_file);
            order.push(Entry {
                original,
                name,
                is_file,
                parent,
                save_as,
            });
        }

        let keeping = order.iter().filter(|e| e.save_as == e.name);
        let renaming = order.iter().filter(|e| e.save_as != e.name);
        for entry in keeping.chain(renaming) {
            let folder_key = key(&entry.parent);
            let names = used.entry(folder_key).or_default();
            let mut candidate = entry.save_as.clone();
            if candidate != entry.name {
                let mut count = 2usize;
                while names.contains(&key(&candidate)) {
                    candidate = shortened(&entry.save_as, entry.is_file, &format!(" ({count})"));
                    count += 1;
                }
            }
            names.insert(key(&candidate));
            renamed.insert(entry.original.clone(), candidate);
        }

        for (idx, segs) in checked.iter().enumerate() {
            if level < segs.len() {
                let orig = segs[..=level].join("/");
                if let Some(r) = renamed.get(&orig) {
                    saved[idx].push(r.clone());
                }
            }
        }
    }

    refuse_collisions(&saved)?;

    let sep = std::path::MAIN_SEPARATOR_STR;
    Ok(files
        .iter()
        .enumerate()
        .map(|(i, f)| TorrentFileInfo {
            path: saved[i].join(sep),
            length: f.length,
        })
        .collect())
}

pub fn owned_torrent_files(
    root: &Path,
    files: &[String],
) -> VResult<(Vec<std::path::PathBuf>, Vec<std::path::PathBuf>)> {
    let mut targets = Vec::new();
    let mut folders: HashSet<std::path::PathBuf> = HashSet::from([root.to_path_buf()]);
    for file in files {
        let rel = Path::new(file);
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(VelocityError::Message(
                "Velocity can’t safely remove this torrent’s files.".into(),
            ));
        }
        let target = root.join(rel);
        let mut parent = target.parent();
        while let Some(p) = parent {
            if let Ok(meta) = std::fs::symlink_metadata(p)
                && meta.file_type().is_symlink()
            {
                return Err(VelocityError::Message(
                    "A torrent folder is now a link. Manage its files in your file browser."
                        .into(),
                ));
            }
            folders.insert(p.to_path_buf());
            if p == root {
                break;
            }
            parent = p.parent();
        }
        if let Ok(meta) = std::fs::symlink_metadata(&target) {
            if meta.is_dir() {
                return Err(VelocityError::Message(
                    "A torrent file is now a folder. Manage it in your file browser.".into(),
                ));
            }
            targets.push(target);
        }
    }
    let mut folder_list: Vec<_> = folders.into_iter().collect();
    folder_list.sort_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
    Ok((targets, folder_list))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_path_traversal() {
        let err = safe_torrent_paths(&[TorrentFileInfo {
            path: "../escape.txt".into(),
            length: 10,
        }])
        .unwrap_err();
        assert!(err.to_string().contains("can't save safely"));
    }
}
