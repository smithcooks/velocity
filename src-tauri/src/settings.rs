use crate::download::storage::{read_json_file, write_atomic_json};
use crate::error::{VResult, VelocityError};
use crate::types::{
    AppSettings, DOWNLOADS_AT_ONCE_MAX, DOWNLOADS_AT_ONCE_MIN, DownloadSchedule,
    NetworkInterfaceInfo, NetworkPreferences, ProxyConfig, ThemeSource,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::NaiveDate;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[cfg(windows)]
pub fn can_seal_passwords() -> bool {
    true
}

#[cfg(not(windows))]
pub fn can_seal_passwords() -> bool {
    false
}

#[cfg(windows)]
pub fn seal_secret(plain: &str) -> Option<String> {
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Cryptography::{CRYPT_INTEGER_BLOB, CryptProtectData};

    let bytes = plain.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let in_blob = CRYPT_INTEGER_BLOB {
        cbData: bytes.len() as u32,
        pbData: bytes.as_ptr() as *mut u8,
    };
    let mut out_blob = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: std::ptr::null_mut(),
    };
    // SAFETY: DPAPI protects `in_blob` for the current user and allocates `out_blob.pbData`,
    // which we copy and free via `LocalFree`.
    unsafe {
        if CryptProtectData(
            &in_blob,
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            &mut out_blob,
        ) == 0
        {
            return None;
        }
        let slice = std::slice::from_raw_parts(out_blob.pbData, out_blob.cbData as usize);
        let encoded = STANDARD.encode(slice);
        LocalFree(out_blob.pbData as _);
        Some(encoded)
    }
}

#[cfg(not(windows))]
pub fn seal_secret(_plain: &str) -> Option<String> {
    None
}

#[cfg(windows)]
pub fn unseal_secret(sealed: &str) -> Option<String> {
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Cryptography::{CRYPT_INTEGER_BLOB, CryptUnprotectData};

    let raw = STANDARD.decode(sealed).ok()?;
    let in_blob = CRYPT_INTEGER_BLOB {
        cbData: raw.len() as u32,
        pbData: raw.as_ptr() as *mut u8,
    };
    let mut out_blob = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: std::ptr::null_mut(),
    };
    // SAFETY: DPAPI decrypts `in_blob` into `out_blob.pbData`, which we copy and free.
    unsafe {
        if CryptUnprotectData(
            &in_blob,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            &mut out_blob,
        ) == 0
        {
            return None;
        }
        let slice = std::slice::from_raw_parts(out_blob.pbData, out_blob.cbData as usize);
        let decoded = String::from_utf8(slice.to_vec()).ok();
        LocalFree(out_blob.pbData as _);
        decoded
    }
}

#[cfg(not(windows))]
pub fn unseal_secret(_sealed: &str) -> Option<String> {
    None
}

pub fn valid_schedule(s: &DownloadSchedule) -> bool {
    if s.start_minute >= 1440 || s.end_minute >= 1440 || s.start_minute == s.end_minute {
        return false;
    }
    if s.days.is_empty() || s.days.iter().any(|&d| d > 6) {
        return false;
    }
    if let Some(end_date) = &s.end_date
        && NaiveDate::parse_from_str(end_date, "%Y-%m-%d").is_err()
    {
        return false;
    }
    true
}

pub fn same_proxy_endpoint(a: &ProxyConfig, b: &ProxyConfig) -> bool {
    let norm_host = |h: &str| {
        h.trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase()
    };
    let norm_user = |u: &Option<String>| {
        u.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    a.proxy_type == b.proxy_type
        && norm_host(&a.host) == norm_host(&b.host)
        && a.port == b.port
        && norm_user(&a.username) == norm_user(&b.username)
}

pub fn carry_over_device_preferences(
    saved: &NetworkPreferences,
    networks: &[NetworkInterfaceInfo],
) -> Option<NetworkPreferences> {
    let mut updated = saved.clone();
    let mut changed = false;
    for iface in networks {
        if iface.id != iface.device
            && !updated.contains_key(&iface.id)
            && let Some(old) = updated.remove(&iface.device)
        {
            updated.insert(iface.id.clone(), old);
            changed = true;
        }
    }
    changed.then_some(updated)
}

pub fn network_preferences_for_window(prefs: &NetworkPreferences) -> NetworkPreferences {
    prefs
        .iter()
        .map(|(k, pref)| {
            let mut p = pref.clone();
            if let Some(proxy) = &mut p.proxy {
                proxy.password = None;
                proxy.sealed_password = None;
            }
            (k.clone(), p)
        })
        .collect()
}

pub struct SettingsStore {
    path: PathBuf,
    in_memory_proxy_passwords: Mutex<HashMap<String, String>>,
    lock: Mutex<()>,
}

impl SettingsStore {
    pub fn new(app_data_dir: &Path) -> Self {
        Self {
            path: app_data_dir.join("app-settings.json"),
            in_memory_proxy_passwords: Mutex::new(HashMap::new()),
            lock: Mutex::new(()),
        }
    }

    pub fn load(&self) -> AppSettings {
        let _guard = self.lock.lock().unwrap();
        let mut settings: AppSettings = read_json_file(&self.path)
            .ok()
            .flatten()
            .unwrap_or_default();
        self.sanitize_settings(&mut settings);
        let mem = self.in_memory_proxy_passwords.lock().unwrap();
        if let Some(prefs) = &mut settings.network_preferences {
            for (id, pref) in prefs.iter_mut() {
                if let Some(proxy) = &mut pref.proxy {
                    let known = mem
                        .get(id)
                        .cloned()
                        .or_else(|| proxy.sealed_password.as_deref().and_then(unseal_secret))
                        .or_else(|| proxy.password.clone());
                    let had = known.is_some() || proxy.sealed_password.is_some();
                    proxy.password = known;
                    proxy.has_password = had.then_some(true);
                }
            }
        }
        settings
    }

    pub fn save_patch(&self, patch: AppSettings) -> VResult<AppSettings> {
        if let Some(sched) = &patch.download_schedule
            && !valid_schedule(sched)
        {
            return Err(VelocityError::Message(
                "Choose different start and stop times and at least one day.".into(),
            ));
        }

        let _guard = self.lock.lock().unwrap();
        let mut saved: AppSettings = read_json_file(&self.path)
            .ok()
            .flatten()
            .unwrap_or_default();
        self.sanitize_settings(&mut saved);

        if let Some(v) = patch.v1_error_reporting {
            saved.v1_error_reporting = Some(v);
        }
        if let Some(v) = patch.download_schedule {
            saved.download_schedule = Some(v);
        }
        if let Some(v) = patch.theme_source {
            saved.theme_source = Some(v);
        }
        if let Some(v) = patch.auto_update {
            saved.auto_update = Some(v);
        }
        if let Some(v) = patch.destination_dir {
            saved.destination_dir = Some(v);
        }
        if let Some(v) = patch.default_destination_dir {
            if v.is_empty() {
                saved.default_destination_dir = None;
            } else {
                saved.default_destination_dir = Some(v);
            }
        }
        if let Some(v) = patch.downloads_at_once {
            saved.downloads_at_once = Some(v.clamp(DOWNLOADS_AT_ONCE_MIN, DOWNLOADS_AT_ONCE_MAX));
        }
        if let Some(v) = patch.speed_limit {
            saved.speed_limit = if v == 0 { None } else { Some(v) };
        }
        if let Some(v) = patch.slow_mode {
            saved.slow_mode = Some(v);
        }
        if let Some(v) = patch.slow_mode_speed {
            saved.slow_mode_speed = Some(v);
        }
        if let Some(v) = patch.speed_unit {
            saved.speed_unit = Some(v);
        }
        if let Some(v) = patch.language {
            saved.language = Some(v);
        }
        if let Some(v) = patch.browser_extension_used {
            saved.browser_extension_used = Some(v);
        }
        if let Some(v) = patch.open_at_login {
            saved.open_at_login = Some(v);
        }
        if let Some(v) = patch.start_minimized {
            saved.start_minimized = Some(v);
        }

        if let Some(sent_prefs) = patch.network_preferences {
            let prev_prefs = saved.network_preferences.unwrap_or_default();
            let mut mem = self.in_memory_proxy_passwords.lock().unwrap();
            mem.retain(|id, _| sent_prefs.contains_key(id));
            let mut next_prefs = HashMap::new();
            for (id, mut pref) in sent_prefs {
                if let Some(proxy) = &mut pref.proxy {
                    let typed_password = proxy.password.take();
                    proxy.sealed_password = None;
                    proxy.has_password = None;
                    let kept = prev_prefs.get(&id).and_then(|p| p.proxy.as_ref());

                    match typed_password.as_deref() {
                        None => {
                            if let Some(prev_proxy) = kept
                                && same_proxy_endpoint(prev_proxy, proxy)
                            {
                                proxy.sealed_password = prev_proxy.sealed_password.clone();
                                proxy.password = prev_proxy.password.clone();
                            } else {
                                mem.remove(&id);
                            }
                        }
                        Some("") => {
                            mem.remove(&id);
                        }
                        Some(pw) => {
                            if let Some(sealed) = seal_secret(pw) {
                                mem.remove(&id);
                                proxy.sealed_password = Some(sealed);
                            } else {
                                mem.insert(id.clone(), pw.to_string());
                            }
                        }
                    }
                } else {
                    mem.remove(&id);
                }
                next_prefs.insert(id, pref);
            }
            saved.network_preferences = Some(next_prefs);
        }

        self.sanitize_settings(&mut saved);
        self.seal_in_place(&mut saved);
        write_atomic_json(&self.path, &saved)?;
        drop(_guard);
        Ok(self.load())
    }

    pub fn update_raw_patch(&self, patch_json: &serde_json::Value) -> VResult<AppSettings> {
        if let Some(obj) = patch_json.as_object()
            && let Some(sched_val) = obj.get("downloadSchedule")
            && !sched_val.is_null()
            && let Ok(sched) = serde_json::from_value::<DownloadSchedule>(sched_val.clone())
            && !valid_schedule(&sched)
        {
            return Err(VelocityError::Message(
                "Choose different start and stop times and at least one day.".into(),
            ));
        }
        let _guard = self.lock.lock().unwrap();
        let mut current: serde_json::Value = read_json_file(&self.path)
            .ok()
            .flatten()
            .unwrap_or_else(|| serde_json::json!({}));

        if let (Some(dst), Some(src)) = (current.as_object_mut(), patch_json.as_object()) {
            let prev_settings: AppSettings = serde_json::from_value(serde_json::Value::Object(dst.clone()))
                .unwrap_or_default();
            for (k, v) in src {
                if v.is_null() {
                    dst.remove(k);
                } else {
                    dst.insert(k.clone(), v.clone());
                }
            }
            if src.contains_key("defaultDestinationDir")
                && src.get("defaultDestinationDir").is_some_and(|v| {
                    v.is_null() || v.as_str().is_some_and(|s| s.is_empty())
                })
            {
                dst.remove("defaultDestinationDir");
            }
            let mut next: AppSettings =
                serde_json::from_value(serde_json::Value::Object(dst.clone())).unwrap_or_default();
            if src.contains_key("networkPreferences") {
                let sent = next.network_preferences.take().unwrap_or_default();
                let prev_prefs = prev_settings.network_preferences.unwrap_or_default();
                let mut mem = self.in_memory_proxy_passwords.lock().unwrap();
                mem.retain(|id, _| sent.contains_key(id));
                let mut rebuilt = HashMap::new();
                for (id, mut pref) in sent {
                    if let Some(proxy) = &mut pref.proxy {
                        let typed = proxy.password.take();
                        proxy.sealed_password = None;
                        proxy.has_password = None;
                        let kept = prev_prefs.get(&id).and_then(|p| p.proxy.as_ref());
                        match typed.as_deref() {
                            None => {
                                if let Some(prev_proxy) = kept
                                    && same_proxy_endpoint(prev_proxy, proxy)
                                {
                                    proxy.sealed_password = prev_proxy.sealed_password.clone();
                                    proxy.password = prev_proxy.password.clone();
                                } else {
                                    mem.remove(&id);
                                }
                            }
                            Some("") => {
                                mem.remove(&id);
                            }
                            Some(pw) => {
                                if let Some(sealed) = seal_secret(pw) {
                                    mem.remove(&id);
                                    proxy.sealed_password = Some(sealed);
                                } else {
                                    mem.insert(id.clone(), pw.to_string());
                                }
                            }
                        }
                    } else {
                        mem.remove(&id);
                    }
                    rebuilt.insert(id, pref);
                }
                next.network_preferences = Some(rebuilt);
            }
            self.sanitize_settings(&mut next);
            self.seal_in_place(&mut next);
            write_atomic_json(&self.path, &next)?;
        }
        drop(_guard);
        Ok(self.load())
    }

    pub fn carry_over(&self, networks: &[NetworkInterfaceInfo]) -> bool {
        let _guard = self.lock.lock().unwrap();
        let mut settings: AppSettings = read_json_file(&self.path)
            .ok()
            .flatten()
            .unwrap_or_default();
        self.sanitize_settings(&mut settings);
        let prefs = settings.network_preferences.clone().unwrap_or_default();
        if let Some(next_prefs) = carry_over_device_preferences(&prefs, networks) {
            settings.network_preferences = Some(next_prefs);
            let _ = write_atomic_json(&self.path, &settings);
            return true;
        }
        false
    }

    pub fn seal_proxy_passwords(&self) {
        if !can_seal_passwords() {
            return;
        }
        let _guard = self.lock.lock().unwrap();
        let Ok(Some(mut settings)) = read_json_file::<AppSettings>(&self.path) else {
            return;
        };
        let needs_sealing = settings
            .network_preferences
            .as_ref()
            .is_some_and(|prefs| {
                prefs.values().any(|p| {
                    p.proxy
                        .as_ref()
                        .is_some_and(|px| px.password.as_deref().is_some_and(|s| !s.is_empty()))
                })
            });
        if needs_sealing {
            self.sanitize_settings(&mut settings);
            self.seal_in_place(&mut settings);
            let _ = write_atomic_json(&self.path, &settings);
        }
    }

    fn seal_in_place(&self, settings: &mut AppSettings) {
        if let Some(prefs) = &mut settings.network_preferences {
            for pref in prefs.values_mut() {
                if let Some(proxy) = &mut pref.proxy
                    && let Some(pw) = proxy.password.take()
                    && !pw.is_empty()
                {
                    if let Some(sealed) = seal_secret(&pw) {
                        proxy.sealed_password = Some(sealed);
                    } else {
                        proxy.password = Some(pw);
                    }
                }
            }
        }
    }

    fn sanitize_settings(&self, settings: &mut AppSettings) {
        if let Some(sched) = &settings.download_schedule
            && !valid_schedule(sched)
        {
            settings.download_schedule = Some(DownloadSchedule {
                enabled: true,
                start_minute: 0,
                end_minute: 7 * 60,
                days: Vec::new(),
                end_date: None,
            });
        }
        if let Some(dir) = &settings.destination_dir
            && !Path::new(dir).is_absolute()
        {
            settings.destination_dir = None;
        }
        if let Some(dir) = &settings.default_destination_dir
            && !Path::new(dir).is_absolute()
        {
            settings.default_destination_dir = None;
        }
        if let Some(n) = settings.downloads_at_once {
            settings.downloads_at_once =
                Some(n.clamp(DOWNLOADS_AT_ONCE_MIN, DOWNLOADS_AT_ONCE_MAX));
        }
        if settings.speed_limit == Some(0) {
            settings.speed_limit = None;
        }
        if settings.slow_mode_speed == Some(0) {
            settings.slow_mode_speed = None;
        }
        if let Some(prefs) = &mut settings.network_preferences {
            prefs.retain(|_, pref| {
                if pref.speed_limit == Some(0) {
                    pref.speed_limit = None;
                }
                if pref.data_limit == Some(0) {
                    pref.data_limit = None;
                }
                if let Some(proxy) = &mut pref.proxy {
                    proxy.host = proxy.host.trim().to_string();
                    if proxy.port == 0 {
                        proxy.port = 8080;
                    }
                    proxy.has_password = None;
                }
                pref.custom_name.is_some()
                    || pref.color_id.is_some()
                    || pref.proxy.is_some()
                    || pref.off == Some(true)
                    || pref.speed_limit.is_some()
                    || pref.data_limit.is_some()
                    || pref.data_limit_period.is_some()
            });
        }
    }
}

pub fn default_theme_source(settings: &AppSettings) -> ThemeSource {
    settings.theme_source.unwrap_or(ThemeSource::Dark)
}
