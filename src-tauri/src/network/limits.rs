use crate::download::storage::{read_compressed_json, write_compressed_json};
use crate::error::VResult;
use crate::types::{AppSettings, DEFAULT_SLOW_MODE_SPEED, DataLimitPeriod};
use chrono::{Datelike, Local, TimeZone};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn data_period_key(period: DataLimitPeriod, time_ms: i64) -> String {
    let dt = Local
        .timestamp_millis_opt(time_ms)
        .single()
        .unwrap_or_else(Local::now);
    let date = dt.date_naive();
    match period {
        DataLimitPeriod::Month => format!("{:04}-{:02}", date.year(), date.month()),
        DataLimitPeriod::Day => {
            format!("{:04}-{:02}-{:02}", date.year(), date.month(), date.day())
        }
        DataLimitPeriod::Week => {
            let days_from_mon = date.weekday().num_days_from_monday() as i64;
            let mon = date - chrono::Duration::days(days_from_mon);
            format!("{:04}-{:02}-{:02}", mon.year(), mon.month(), mon.day())
        }
    }
}

struct Bucket {
    rate: f64,
    tokens: f64,
    at_ms: i64,
}

impl Bucket {
    fn new(rate: u64, now: i64) -> Self {
        Self {
            rate: rate as f64,
            tokens: 0.0,
            at_ms: now,
        }
    }

    fn take(&mut self, bytes: u64, now: i64) -> u64 {
        let elapsed = ((now - self.at_ms).max(0) as f64) / 1000.0;
        self.tokens = (self.tokens + elapsed * self.rate).min(self.rate);
        self.at_ms = now;
        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            0
        } else {
            ((-self.tokens / self.rate) * 1000.0).ceil() as u64
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UsageBucket {
    key: String,
    bytes: HashMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredUsage {
    day: UsageBucket,
    week: UsageBucket,
    month: UsageBucket,
}

impl StoredUsage {
    fn fresh(now: i64) -> Self {
        Self {
            day: UsageBucket {
                key: data_period_key(DataLimitPeriod::Day, now),
                bytes: HashMap::new(),
            },
            week: UsageBucket {
                key: data_period_key(DataLimitPeriod::Week, now),
                bytes: HashMap::new(),
            },
            month: UsageBucket {
                key: data_period_key(DataLimitPeriod::Month, now),
                bytes: HashMap::new(),
            },
        }
    }

    fn bucket_mut(&mut self, period: DataLimitPeriod) -> &mut UsageBucket {
        match period {
            DataLimitPeriod::Day => &mut self.day,
            DataLimitPeriod::Week => &mut self.week,
            DataLimitPeriod::Month => &mut self.month,
        }
    }

    fn bucket(&self, period: DataLimitPeriod) -> &UsageBucket {
        match period {
            DataLimitPeriod::Day => &self.day,
            DataLimitPeriod::Week => &self.week,
            DataLimitPeriod::Month => &self.month,
        }
    }

    fn rollover(&mut self, now: i64) -> bool {
        let mut changed = false;
        for period in [
            DataLimitPeriod::Day,
            DataLimitPeriod::Week,
            DataLimitPeriod::Month,
        ] {
            let expected = data_period_key(period, now);
            let b = self.bucket_mut(period);
            if b.key != expected {
                b.key = expected;
                b.bytes.clear();
                changed = true;
            }
        }
        changed
    }
}

struct LimitsInner {
    total: Option<Bucket>,
    per_network: HashMap<String, Bucket>,
    data_limits: HashMap<String, u64>,
    periods: HashMap<String, DataLimitPeriod>,
    usage: StoredUsage,
    dirty: bool,
    last_saved_ms: i64,
}

pub struct Limits {
    path: PathBuf,
    inner: Mutex<LimitsInner>,
    on_limit_reached: Arc<dyn Fn() + Send + Sync>,
}

impl Limits {
    pub fn load(app_data_dir: &Path, on_limit_reached: Arc<dyn Fn() + Send + Sync>) -> Self {
        let path = app_data_dir.join("network-usage.json.gz");
        let now = now_ms();
        let mut usage: StoredUsage = read_compressed_json(&path)
            .ok()
            .flatten()
            .unwrap_or_else(|| StoredUsage::fresh(now));
        usage.rollover(now);

        Self {
            path,
            inner: Mutex::new(LimitsInner {
                total: None,
                per_network: HashMap::new(),
                data_limits: HashMap::new(),
                periods: HashMap::new(),
                usage,
                dirty: false,
                last_saved_ms: now,
            }),
            on_limit_reached,
        }
    }

    pub fn configure(&self, settings: &AppSettings) {
        let now = now_ms();
        let mut guard = self.inner.lock().unwrap();
        let global_rate = if settings.slow_mode.unwrap_or(false) {
            Some(settings.slow_mode_speed.unwrap_or(DEFAULT_SLOW_MODE_SPEED))
        } else {
            settings.speed_limit
        };

        match global_rate.filter(|&r| r > 0) {
            Some(rate) => match &mut guard.total {
                Some(b) => b.rate = rate as f64,
                None => guard.total = Some(Bucket::new(rate, now)),
            },
            None => guard.total = None,
        }

        guard.per_network.clear();
        guard.data_limits.clear();
        guard.periods.clear();
        if let Some(prefs) = &settings.network_preferences {
            for (id, pref) in prefs {
                if let Some(rate) = pref.speed_limit.filter(|&r| r > 0) {
                    guard
                        .per_network
                        .insert(id.clone(), Bucket::new(rate, now));
                }
                if let Some(cap) = pref.data_limit.filter(|&c| c > 0) {
                    guard.data_limits.insert(id.clone(), cap);
                }
                if let Some(period) = pref.data_limit_period {
                    guard.periods.insert(id.clone(), period);
                }
            }
        }
    }

    pub fn take(&self, network_id: &str, bytes: u64) -> u64 {
        if bytes == 0 {
            return 0;
        }
        let now = now_ms();
        let mut notify_limit = false;
        let wait_ms = {
            let mut guard = self.inner.lock().unwrap();
            let rolled = guard.usage.rollover(now);
            if rolled {
                guard.dirty = true;
            }
            let period = guard
                .periods
                .get(network_id)
                .copied()
                .unwrap_or(DataLimitPeriod::Month);
            let before = *guard
                .usage
                .bucket(period)
                .bytes
                .get(network_id)
                .unwrap_or(&0);
            for p in [
                DataLimitPeriod::Day,
                DataLimitPeriod::Week,
                DataLimitPeriod::Month,
            ] {
                let b = guard.usage.bucket_mut(p);
                *b.bytes.entry(network_id.to_string()).or_insert(0) += bytes;
            }
            guard.dirty = true;

            if let Some(&cap) = guard.data_limits.get(network_id)
                && before < cap
                && before + bytes >= cap
            {
                notify_limit = true;
            }

            let global_wait = guard
                .total
                .as_mut()
                .map_or(0, |b| b.take(bytes, now));
            let net_wait = guard
                .per_network
                .get_mut(network_id)
                .map_or(0, |b| b.take(bytes, now));

            let should_flush = guard.dirty && now - guard.last_saved_ms >= 10_000;
            if should_flush {
                let snapshot = guard.usage.clone();
                guard.dirty = false;
                guard.last_saved_ms = now;
                let path = self.path.clone();
                std::thread::spawn(move || {
                    let _ = write_compressed_json(&path, &snapshot);
                });
            }
            global_wait.max(net_wait)
        };

        if notify_limit {
            (self.on_limit_reached)();
        }
        wait_ms
    }

    pub fn limit_reached(&self, network_id: &str) -> bool {
        let now = now_ms();
        let mut guard = self.inner.lock().unwrap();
        guard.usage.rollover(now);
        let Some(&cap) = guard.data_limits.get(network_id) else {
            return false;
        };
        let period = guard
            .periods
            .get(network_id)
            .copied()
            .unwrap_or(DataLimitPeriod::Month);
        let used = *guard
            .usage
            .bucket(period)
            .bytes
            .get(network_id)
            .unwrap_or(&0);
        used >= cap
    }

    pub fn used_by_period(&self) -> HashMap<String, u64> {
        let now = now_ms();
        let mut guard = self.inner.lock().unwrap();
        guard.usage.rollover(now);
        let mut out = HashMap::new();
        for p in [
            DataLimitPeriod::Day,
            DataLimitPeriod::Week,
            DataLimitPeriod::Month,
        ] {
            for id in guard.usage.bucket(p).bytes.keys() {
                if !out.contains_key(id) {
                    let period = guard
                        .periods
                        .get(id)
                        .copied()
                        .unwrap_or(DataLimitPeriod::Month);
                    let used = *guard.usage.bucket(period).bytes.get(id).unwrap_or(&0);
                    out.insert(id.clone(), used);
                }
            }
        }
        out
    }

    pub fn reset_usage(&self, network_id: &str) -> VResult<()> {
        let now = now_ms();
        let snapshot = {
            let mut guard = self.inner.lock().unwrap();
            guard.usage.rollover(now);
            for p in [
                DataLimitPeriod::Day,
                DataLimitPeriod::Week,
                DataLimitPeriod::Month,
            ] {
                guard.usage.bucket_mut(p).bytes.remove(network_id);
            }
            guard.dirty = false;
            guard.last_saved_ms = now;
            guard.usage.clone()
        };
        write_compressed_json(&self.path, &snapshot)
    }

    pub fn save(&self) -> VResult<()> {
        let snapshot = {
            let mut guard = self.inner.lock().unwrap();
            if !guard.dirty {
                return Ok(());
            }
            guard.dirty = false;
            guard.last_saved_ms = now_ms();
            guard.usage.clone()
        };
        write_compressed_json(&self.path, &snapshot)
    }
}
