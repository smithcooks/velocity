use crate::types::{NzbPostProcess, PostProcessStage};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct PostProcessOutput {
    pub summary: Option<NzbPostProcess>,
    pub downloaded_files: Option<Vec<String>>,
}

fn find_executable(names: &[&str], extra_paths: &[&str]) -> Option<PathBuf> {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        for name in names {
            let p = dir.join(name);
            if p.is_file() {
                return Some(p);
            }
            let res = dir.join("resources").join(name);
            if res.is_file() {
                return Some(res);
            }
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for entry in std::env::split_paths(&path_var) {
            for name in names {
                let p = entry.join(name);
                if p.is_file() {
                    return Some(p);
                }
            }
        }
    }
    for extra in extra_paths {
        let p = PathBuf::from(extra);
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

fn par2_bin() -> Option<PathBuf> {
    if cfg!(windows) {
        find_executable(
            &["par2.exe", "par2j.exe", "par2j64.exe"],
            &[r"C:\Program Files\MultiPar\par2j64.exe"],
        )
    } else {
        find_executable(&["par2", "par2cmdline"], &["/usr/bin/par2", "/usr/local/bin/par2"])
    }
}

fn sevenzip_bin() -> Option<PathBuf> {
    if cfg!(windows) {
        find_executable(
            &["7z.exe", "7za.exe", "7zz.exe"],
            &[
                r"C:\Program Files\7-Zip\7z.exe",
                r"C:\Program Files (x86)\7-Zip\7z.exe",
            ],
        )
    } else {
        find_executable(
            &["7zz", "7z", "7za"],
            &["/usr/bin/7z", "/usr/local/bin/7z", "/usr/bin/7zz"],
        )
    }
}

fn unrar_bin() -> Option<PathBuf> {
    if cfg!(windows) {
        find_executable(
            &["UnRAR.exe", "unrar.exe"],
            &[
                r"C:\Program Files\WinRAR\UnRAR.exe",
                r"C:\Program Files (x86)\WinRAR\UnRAR.exe",
            ],
        )
    } else {
        find_executable(&["unrar"], &["/usr/bin/unrar", "/usr/local/bin/unrar"])
    }
}

fn list_dir_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_file())
        .collect()
}

fn is_par2_volume(name_lower: &str) -> bool {
    name_lower.contains(".vol") && name_lower.ends_with(".par2")
}

fn is_first_archive(name_lower: &str) -> bool {
    if name_lower.ends_with(".7z")
        || name_lower.ends_with(".zip")
        || name_lower.ends_with(".tar")
        || name_lower.ends_with(".tgz")
        || name_lower.ends_with(".tar.gz")
        || name_lower.ends_with(".7z.001")
        || name_lower.ends_with(".zip.001")
    {
        return true;
    }
    if name_lower.ends_with(".rar") {
        // Multi-volume RAR: `.part01.rar` / `.part1.rar` is first; `.part02.rar` etc. are not.
        if let Some(pos) = name_lower.rfind(".part") {
            let digits = &name_lower[pos + 5..name_lower.len() - 4];
            if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                return digits.trim_start_matches('0') == "1";
            }
        }
        return true;
    }
    false
}

fn is_archive_part(name_lower: &str) -> bool {
    is_first_archive(name_lower)
        || name_lower.ends_with(".rar")
        || regex_like_split_part(name_lower)
}

fn regex_like_split_part(name_lower: &str) -> bool {
    if let Some((_, ext)) = name_lower.rsplit_once('.') {
        // .r00, .r01, .001, .002, .z01 ...
        if ext.len() == 3 && ext.chars().all(|c| c.is_ascii_digit()) {
            return true;
        }
        if ext.starts_with('r') && ext.len() == 3 && ext[1..].chars().all(|c| c.is_ascii_digit()) {
            return true;
        }
        if ext.starts_with('z') && ext.len() == 3 && ext[1..].chars().all(|c| c.is_ascii_digit()) {
            return true;
        }
    }
    false
}

pub async fn run_post_process(
    work_dir: &Path,
    has_missing: bool,
    password: Option<&str>,
    on_progress: impl Fn(NzbPostProcess) + Send + Sync,
) -> PostProcessOutput {
    let files_before = list_dir_files(work_dir);
    let par2_indices: Vec<PathBuf> = files_before
        .iter()
        .filter(|p| {
            let lower = p
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            lower.ends_with(".par2") && !is_par2_volume(&lower)
        })
        .cloned()
        .collect();

    let mut summary = NzbPostProcess::default();
    let mut notes = Vec::new();
    let mut all_par2_ok = true;

    if !par2_indices.is_empty() {
        if let Some(par2) = par2_bin() {
            summary.stage = Some(if has_missing {
                PostProcessStage::Repairing
            } else {
                PostProcessStage::Verifying
            });
            summary.percent = Some(0);
            on_progress(summary.clone());

            let total = par2_indices.len();
            let mut repaired_any = false;
            for (idx, idx_file) in par2_indices.iter().enumerate() {
                let mut cmd = Command::new(&par2);
                cmd.current_dir(work_dir).arg("r").arg("-q").arg(idx_file);
                #[cfg(windows)]
                {
                    #[allow(unused_imports)]
                    use std::os::windows::process::CommandExt;
                    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                    cmd.creation_flags(CREATE_NO_WINDOW);
                }
                match cmd.output().await {
                    Ok(out) if out.status.success() => {
                        let stdout = String::from_utf8_lossy(&out.stdout);
                        if stdout.to_ascii_lowercase().contains("repaired") || has_missing {
                            repaired_any = true;
                        }
                    }
                    Ok(_) => {
                        all_par2_ok = false;
                        notes.push("PAR2 verification/repair did not complete cleanly.".to_string());
                    }
                    Err(e) => {
                        all_par2_ok = false;
                        notes.push(format!("Could not run PAR2 tool: {e}"));
                    }
                }
                summary.percent = Some((((idx + 1) * 100) / total) as u32);
                on_progress(summary.clone());
            }
            summary.repaired = Some(repaired_any);
            if all_par2_ok {
                for p in list_dir_files(work_dir) {
                    if p.extension()
                        .and_then(|e| e.to_str())
                        .is_some_and(|e| e.eq_ignore_ascii_case("par2"))
                    {
                        let _ = std::fs::remove_file(p);
                    }
                }
            }
        } else if has_missing {
            notes.push("Some articles were missing; install par2 to repair automatically.".into());
        }
    }

    let current_files = list_dir_files(work_dir);
    let archives: Vec<PathBuf> = current_files
        .iter()
        .filter(|p| {
            let lower = p
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            is_first_archive(&lower)
        })
        .cloned()
        .collect();

    let before_names: HashSet<PathBuf> = current_files.iter().cloned().collect();
    let mut unpacked_ok = false;

    if !archives.is_empty() {
        summary.stage = Some(PostProcessStage::Unpacking);
        summary.percent = Some(0);
        on_progress(summary.clone());

        let total = archives.len();
        let mut all_extracted = true;
        for (idx, arch) in archives.iter().enumerate() {
            let lower = arch
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let extracted = if lower.ends_with(".rar") && unrar_bin().is_some() {
                let bin = unrar_bin().unwrap();
                let mut cmd = Command::new(bin);
                cmd.current_dir(work_dir).arg("x").arg("-o+").arg("-y");
                if let Some(pw) = password.filter(|p| !p.is_empty()) {
                    cmd.arg(format!("-p{pw}"));
                } else {
                    cmd.arg("-p-");
                }
                cmd.arg(arch);
                #[cfg(windows)]
                {
                    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                    cmd.creation_flags(CREATE_NO_WINDOW);
                }
                cmd.output().await.is_ok_and(|o| o.status.success())
            } else if let Some(bin) = sevenzip_bin() {
                let mut cmd = Command::new(bin);
                cmd.current_dir(work_dir).arg("x").arg("-y");
                if let Some(pw) = password.filter(|p| !p.is_empty()) {
                    cmd.arg(format!("-p{pw}"));
                } else {
                    cmd.arg("-p");
                }
                cmd.arg(arch);
                #[cfg(windows)]
                {
                    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                    cmd.creation_flags(CREATE_NO_WINDOW);
                }
                cmd.output().await.is_ok_and(|o| o.status.success())
            } else {
                notes.push("Install 7-Zip or UnRAR to unpack NZB archives automatically.".into());
                all_extracted = false;
                break;
            };
            if !extracted {
                all_extracted = false;
                notes.push(format!(
                    "Could not unpack {} (archive may be damaged or need a password).",
                    arch.file_name().unwrap_or_default().to_string_lossy()
                ));
            }
            summary.percent = Some((((idx + 1) * 100) / total) as u32);
            on_progress(summary.clone());
        }

        if all_extracted && all_par2_ok {
            unpacked_ok = true;
            summary.unpacked = Some(true);
            for p in &current_files {
                let lower = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if is_archive_part(&lower) {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
    }

    let after_files = list_dir_files(work_dir);
    let mut new_rel: Vec<String> = Vec::new();
    let mut all_rel: Vec<String> = Vec::new();
    for p in &after_files {
        if let Ok(rel) = p.strip_prefix(work_dir) {
            let s = rel.to_string_lossy().into_owned();
            all_rel.push(s.clone());
            if unpacked_ok && !before_names.contains(p) {
                new_rel.push(s);
            }
        }
    }
    if unpacked_ok {
        summary.unpacked_names = Some(new_rel);
        summary.unpacked_files = Some(all_rel.clone());
    }
    if !notes.is_empty() {
        summary.note = Some(notes.join(" "));
    }
    summary.stage = None;
    summary.percent = None;

    let has_summary = summary.repaired.is_some()
        || summary.unpacked.is_some()
        || summary.note.is_some();

    PostProcessOutput {
        summary: has_summary.then_some(summary),
        downloaded_files: if all_rel.is_empty() {
            None
        } else {
            Some(all_rel)
        },
    }
}
