use std::collections::HashMap;

pub const RECOVER_MS: i64 = 60_000;
pub const DISK_PATIENCE_MS: i64 = 500;
pub const DISK_RECOVER_MS: i64 = 10_000;
pub const DISK_STALLED_MS: i64 = 500;

#[derive(Debug, Clone)]
pub struct NetworkSnapshot {
    pub id: String,
    pub streams: usize,
    pub answered: usize,
    pub refused: usize,
    pub served: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskReading {
    Behind,
    KeepingUp,
    Unknown,
}

#[derive(Debug, Clone, Copy)]
pub struct DiskSnapshot {
    pub reading: DiskReading,
    pub since: i64,
}

pub struct Snapshot {
    pub now: i64,
    pub networks: Vec<NetworkSnapshot>,
    pub spare_work: usize,
    pub disk: Option<DiskSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Add { network_id: String, count: usize },
    Retire { network_id: String, count: usize },
}

#[derive(Debug, Clone)]
pub struct DiskWatch {
    pub reading: DiskReading,
    pub since: i64,
    landed_at: i64,
}

impl Default for DiskWatch {
    fn default() -> Self {
        Self {
            reading: DiskReading::Unknown,
            since: 0,
            landed_at: 0,
        }
    }
}

impl DiskWatch {
    pub fn landed(&mut self, now: i64) {
        self.landed_at = now;
    }

    pub fn sample(&mut self, now: i64, writing: usize, held: usize) {
        let reading = if writing == 0 {
            DiskReading::Unknown
        } else if held * 2 <= writing {
            DiskReading::KeepingUp
        } else if now - self.landed_at < DISK_STALLED_MS {
            DiskReading::Behind
        } else {
            DiskReading::Unknown
        };
        if reading == self.reading {
            return;
        }
        self.reading = reading;
        self.since = now;
    }

    pub fn lasted(&self, reading: DiskReading, now: i64) -> i64 {
        if self.reading == reading {
            now - self.since
        } else {
            0
        }
    }

    pub fn reset(&mut self) {
        self.reading = DiskReading::Unknown;
        self.since = 0;
    }
}

struct Ceiling {
    limit: usize,
    since: i64,
}

pub struct ConcurrencyController {
    max_per_network: usize,
    grows: bool,
    ceilings: HashMap<String, Ceiling>,
    disk_cap: Option<usize>,
    disk_from: i64,
}

impl ConcurrencyController {
    pub fn new(max_per_network: usize, grows: bool) -> Self {
        Self {
            max_per_network,
            grows,
            ceilings: HashMap::new(),
            disk_cap: None,
            disk_from: 0,
        }
    }

    pub fn limit(&self, network_id: &str, share: usize) -> usize {
        self.max_per_network
            .min(share)
            .min(self.ceilings.get(network_id).map_or(usize::MAX, |c| c.limit))
            .min(self.disk_cap.unwrap_or(usize::MAX))
    }

    pub fn tick(&mut self, snapshot: &Snapshot, share_of: impl Fn(&str) -> usize) -> Vec<Action> {
        let mut actions = Vec::new();
        let now = snapshot.now;
        let mut spare = snapshot.spare_work;
        if self.grows {
            self.judge_disk(snapshot);
        }
        let disk_holds = self.grows
            && snapshot
                .disk
                .is_some_and(|d| d.reading != DiskReading::KeepingUp);

        for net in &snapshot.networks {
            let refused_now = net.refused > 0 && net.served > 0;
            if refused_now {
                let prev_limit = self.ceilings.get(&net.id).map_or(usize::MAX, |c| c.limit);
                let limit = net.streams.saturating_sub(net.refused).min(prev_limit).max(1);
                self.ceilings.insert(
                    net.id.clone(),
                    Ceiling {
                        limit,
                        since: now,
                    },
                );
            } else if net.refused == 0
                && let Some(entry) = self.ceilings.get_mut(&net.id)
                && now - entry.since >= RECOVER_MS
            {
                entry.limit += 1;
                entry.since = now;
                if entry.limit >= self.max_per_network {
                    self.ceilings.remove(&net.id);
                }
            }

            let ceiling = self.limit(&net.id, share_of(&net.id));
            if net.streams > ceiling {
                actions.push(Action::Retire {
                    network_id: net.id.clone(),
                    count: net.streams - ceiling,
                });
                continue;
            }
            if net.refused > 0 || disk_holds || net.streams == 0 || net.answered < net.streams {
                continue;
            }
            let max_add = if self.grows { net.streams } else { usize::MAX };
            let count = max_add.min(ceiling.saturating_sub(net.streams)).min(spare);
            if count < 1 {
                continue;
            }
            spare -= count;
            actions.push(Action::Add {
                network_id: net.id.clone(),
                count,
            });
        }
        actions
    }

    fn judge_disk(&mut self, snapshot: &Snapshot) {
        let Some(disk) = snapshot.disk else {
            return;
        };
        let streams = snapshot
            .networks
            .iter()
            .map(|n| n.streams)
            .max()
            .unwrap_or(0);
        let lasted = snapshot.now - disk.since.max(self.disk_from);
        if disk.reading == DiskReading::Behind && lasted >= DISK_PATIENCE_MS && streams > 1 {
            self.disk_cap = Some(streams.div_ceil(2));
        } else if let Some(cap) = self.disk_cap
            && disk.reading == DiskReading::KeepingUp
        {
            if streams < cap || lasted < DISK_RECOVER_MS {
                return;
            }
            self.disk_cap = if cap * 2 >= self.max_per_network {
                None
            } else {
                Some(cap * 2)
            };
        } else {
            return;
        }
        self.disk_from = snapshot.now;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_streams_when_answered_and_spare_work_exists() {
        let mut ctrl = ConcurrencyController::new(32, true);
        let actions = ctrl.tick(
            &Snapshot {
                now: 1000,
                networks: vec![NetworkSnapshot {
                    id: "wifi".into(),
                    streams: 8,
                    answered: 8,
                    refused: 0,
                    served: 8,
                }],
                spare_work: 20,
                disk: Some(DiskSnapshot {
                    reading: DiskReading::KeepingUp,
                    since: 0,
                }),
            },
            |_| usize::MAX,
        );
        assert_eq!(
            actions,
            vec![Action::Add {
                network_id: "wifi".into(),
                count: 8
            }]
        );
    }
}
