use crate::download::sparse::mark_sparse;
use crate::error::{VResult, VelocityError};
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

const MAX_NAME_ATTEMPTS: usize = 10_000;
const MAX_EXTENSION_BYTES: usize = 32;

pub fn get_default_downloads_dir() -> PathBuf {
    dirs::download_dir()
        .or_else(dirs::home_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn get_home_dir() -> PathBuf {
    dirs::home_dir().unwrap_or_else(|| PathBuf::from("."))
}

pub fn path_exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

pub fn sanitize_file_name(file_name: &str) -> String {
    let mut safe: String = file_name
        .chars()
        .map(|c| {
            if c == '/'
                || c == '\\'
                || c.is_control()
                || (cfg!(windows) && matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
            {
                '_'
            } else {
                c
            }
        })
        .collect();

    if cfg!(windows) {
        safe = safe.trim_end_matches([' ', '.']).to_string();
        let lower = safe.to_ascii_lowercase();
        let base_part = lower.split('.').next().unwrap_or("");
        if matches!(
            base_part,
            "con" | "prn" | "aux" | "nul"
                | "com1" | "com2" | "com3" | "com4" | "com5" | "com6" | "com7" | "com8" | "com9"
                | "lpt1" | "lpt2" | "lpt3" | "lpt4" | "lpt5" | "lpt6" | "lpt7" | "lpt8" | "lpt9"
        ) {
            safe = format!("_{safe}");
        }
    }

    if safe.is_empty() || safe.chars().all(|c| c == '.') {
        "download".to_string()
    } else {
        safe
    }
}

pub fn ensure_directory(dir: &Path) -> VResult<()> {
    match fs::create_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::PermissionDenied && dir.is_dir() => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn split_extension(name: &str, keep_ext: bool) -> (&str, &str) {
    if !keep_ext {
        return (name, "");
    }
    if let Some(dot) = name.rfind('.')
        && dot > 0
    {
        let ext = &name[dot..];
        if ext.len() <= MAX_EXTENSION_BYTES {
            return (&name[..dot], ext);
        }
    }
    (name, "")
}

pub fn truncate_to_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn claim_name(
    directory: &Path,
    raw_name: &str,
    suffix: &str,
    extension: bool,
    mut claim: impl FnMut(&Path) -> VResult<bool>,
) -> VResult<PathBuf> {
    ensure_directory(directory)?;
    let name = sanitize_file_name(raw_name);
    let (stem, ext) = split_extension(&name, extension);
    let reserve = format!(" (9999){suffix}").len() + ext.len();
    let max_base_bytes = 255usize.saturating_sub(reserve);
    let base = truncate_to_bytes(stem, max_base_bytes);

    for counter in 0..MAX_NAME_ATTEMPTS {
        let candidate_name = if counter == 0 {
            format!("{base}{ext}")
        } else {
            format!("{base} ({counter}){ext}")
        };
        let candidate = directory.join(&candidate_name);
        if path_exists(&candidate) {
            continue;
        }
        match claim(&candidate) {
            Ok(true) => return Ok(candidate),
            Ok(false) => continue,
            Err(VelocityError::Io(e)) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }

    Err(VelocityError::Message(format!(
        "Could not find an unused file name for \"{name}\" in {}",
        directory.display()
    )))
}

pub fn staging_path_for(destination: &Path) -> PathBuf {
    let mut os = destination.as_os_str().to_os_string();
    os.push(".velocity");
    PathBuf::from(os)
}

pub fn meta_path_for(destination: &Path) -> PathBuf {
    let mut os = destination.as_os_str().to_os_string();
    os.push(".velocity.meta");
    PathBuf::from(os)
}

pub fn reserve_destination_path(directory: &Path, file_name: &str) -> VResult<PathBuf> {
    claim_name(directory, file_name, ".velocity", true, |candidate| {
        let staging = staging_path_for(candidate);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staging)?;
        if !path_exists(candidate) {
            mark_sparse(&staging);
            return Ok(true);
        }
        let _ = fs::remove_file(&staging);
        Ok(false)
    })
}

pub fn claim_destination_path(directory: &Path, name: &str, folder: bool) -> VResult<PathBuf> {
    claim_name(directory, name, "", !folder, |candidate| {
        if folder {
            fs::create_dir(candidate)?;
        } else {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(candidate)?;
        }
        Ok(true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_dangerous_filenames() {
        assert_eq!(sanitize_file_name("../evil/file.txt"), ".._evil_file.txt");
        assert_eq!(sanitize_file_name("..."), "download");
    }
}
