use crate::download::storage::{read_json_file, write_atomic_json};
use crate::error::{VResult, VelocityError};
use crate::settings::{can_seal_passwords, seal_secret, unseal_secret};
use crate::types::{UsenetServer, UsenetServerBackupView, UsenetServerInput};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const MAX_CONNECTIONS: usize = 50;

#[derive(Debug, Clone)]
pub struct ResolvedServer {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub password: String,
    pub connections: usize,
}

#[derive(Debug, Clone)]
pub struct ResolvedUsenet {
    pub main: ResolvedServer,
    pub backup: Option<ResolvedServer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredEndpoint {
    enabled: bool,
    host: String,
    port: u16,
    tls: bool,
    username: String,
    connections: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    sealed_password: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredUsenet {
    #[serde(skip_serializing_if = "Option::is_none")]
    main: Option<StoredEndpoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backup: Option<StoredEndpoint>,
}

#[derive(Default)]
struct StoreState {
    stored: StoredUsenet,
    main_memory_password: Option<String>,
    backup_memory_password: Option<String>,
}

pub struct UsenetServerStore {
    path: PathBuf,
    state: Mutex<StoreState>,
}

impl UsenetServerStore {
    pub fn load(app_data_dir: &Path) -> Self {
        let path = app_data_dir.join("usenet.json");
        let stored: StoredUsenet = read_json_file(&path).ok().flatten().unwrap_or_default();
        Self {
            path,
            state: Mutex::new(StoreState {
                stored,
                main_memory_password: None,
                backup_memory_password: None,
            }),
        }
    }

    fn validate_input(input: &UsenetServerInput) -> VResult<()> {
        if input.host.trim().is_empty() {
            return Err(VelocityError::Message("Enter a server address".into()));
        }
        if input.port == 0 {
            return Err(VelocityError::Message("Enter a valid port (1-65535)".into()));
        }
        if input.connections == 0 || input.connections > MAX_CONNECTIONS {
            return Err(VelocityError::Message(format!(
                "Connections must be between 1 and {MAX_CONNECTIONS}"
            )));
        }
        Ok(())
    }

    fn resolve_password(
        endpoint: &StoredEndpoint,
        mem: Option<&String>,
    ) -> (Option<String>, bool, bool) {
        if let Some(m) = mem {
            return (Some(m.clone()), true, false);
        }
        if let Some(sealed) = &endpoint.sealed_password {
            if let Some(plain) = unseal_secret(sealed) {
                return (Some(plain), false, false);
            }
            return (None, false, true);
        }
        (None, false, false)
    }

    fn build_view(state: &StoreState) -> Option<UsenetServer> {
        let main = state.stored.main.as_ref()?;
        let (main_pass, main_in_mem, main_unread) =
            Self::resolve_password(main, state.main_memory_password.as_ref());

        let backup = state.stored.backup.as_ref().map(|b| {
            let (b_pass, b_in_mem, b_unread) =
                Self::resolve_password(b, state.backup_memory_password.as_ref());
            UsenetServerBackupView {
                host: b.host.clone(),
                port: b.port,
                tls: b.tls,
                username: b.username.clone(),
                connections: b.connections,
                has_password: b_pass.is_some() || b.sealed_password.is_some(),
                password_in_memory: b_in_mem.then_some(true),
                password_unread: b_unread.then_some(true),
            }
        });

        Some(UsenetServer {
            enabled: main.enabled,
            host: main.host.clone(),
            port: main.port,
            tls: main.tls,
            username: main.username.clone(),
            connections: main.connections,
            has_password: main_pass.is_some() || main.sealed_password.is_some(),
            password_in_memory: main_in_mem.then_some(true),
            password_unread: main_unread.then_some(true),
            backup,
        })
    }

    pub fn view(&self) -> Option<UsenetServer> {
        let g = self.state.lock().unwrap();
        Self::build_view(&g)
    }

    pub fn set_main(&self, input: Option<UsenetServerInput>) -> VResult<Option<UsenetServer>> {
        let mut g = self.state.lock().unwrap();
        let Some(inp) = input else {
            g.stored.main = None;
            g.main_memory_password = None;
            write_atomic_json(&self.path, &g.stored)?;
            return Ok(Self::build_view(&g));
        };
        Self::validate_input(&inp)?;
        let prev_sealed = g.stored.main.as_ref().and_then(|m| m.sealed_password.clone());
        let (sealed_password, mem_pw) = match inp.password {
            Some(ref p) if p.is_empty() => (None, None),
            Some(ref p) => {
                if can_seal_passwords()
                    && let Some(sealed) = seal_secret(p)
                {
                    (Some(sealed), None)
                } else {
                    (None, Some(p.clone()))
                }
            }
            None => (prev_sealed, g.main_memory_password.clone()),
        };

        g.main_memory_password = mem_pw;
        g.stored.main = Some(StoredEndpoint {
            enabled: inp.enabled.unwrap_or(true),
            host: inp.host.trim().to_string(),
            port: inp.port,
            tls: inp.tls,
            username: inp.username.trim().to_string(),
            connections: inp.connections,
            sealed_password,
        });
        write_atomic_json(&self.path, &g.stored)?;
        Ok(Self::build_view(&g))
    }

    pub fn set_backup(&self, input: Option<UsenetServerInput>) -> VResult<Option<UsenetServer>> {
        let mut g = self.state.lock().unwrap();
        let Some(inp) = input else {
            g.stored.backup = None;
            g.backup_memory_password = None;
            write_atomic_json(&self.path, &g.stored)?;
            return Ok(Self::build_view(&g));
        };
        if g.stored.main.is_none() {
            return Err(VelocityError::Message(
                "Configure a primary Usenet server before adding a backup server".into(),
            ));
        }
        Self::validate_input(&inp)?;
        let prev_sealed = g
            .stored
            .backup
            .as_ref()
            .and_then(|m| m.sealed_password.clone());
        let (sealed_password, mem_pw) = match inp.password {
            Some(ref p) if p.is_empty() => (None, None),
            Some(ref p) => {
                if can_seal_passwords()
                    && let Some(sealed) = seal_secret(p)
                {
                    (Some(sealed), None)
                } else {
                    (None, Some(p.clone()))
                }
            }
            None => (prev_sealed, g.backup_memory_password.clone()),
        };
        g.backup_memory_password = mem_pw;
        g.stored.backup = Some(StoredEndpoint {
            enabled: true,
            host: inp.host.trim().to_string(),
            port: inp.port,
            tls: inp.tls,
            username: inp.username.trim().to_string(),
            connections: inp.connections,
            sealed_password,
        });
        write_atomic_json(&self.path, &g.stored)?;
        Ok(Self::build_view(&g))
    }

    pub fn resolve_for_download(&self) -> VResult<ResolvedUsenet> {
        let g = self.state.lock().unwrap();
        let Some(main) = &g.stored.main else {
            return Err(VelocityError::Message(
                "Add a Usenet server in Settings before downloading NZB files.".into(),
            ));
        };
        if !main.enabled {
            return Err(VelocityError::Message(
                "Enable your Usenet server in Settings to download NZB files.".into(),
            ));
        }
        let (main_pass, _, main_unread) =
            Self::resolve_password(main, g.main_memory_password.as_ref());
        if main_unread {
            return Err(VelocityError::Message(
                "Re-enter your Usenet server password in Settings to continue.".into(),
            ));
        }
        let main_resolved = ResolvedServer {
            enabled: main.enabled,
            host: main.host.clone(),
            port: main.port,
            tls: main.tls,
            username: main.username.clone(),
            password: main_pass.unwrap_or_default(),
            connections: main.connections,
        };

        let backup = g.stored.backup.as_ref().and_then(|b| {
            let (b_pass, _, b_unread) = Self::resolve_password(b, g.backup_memory_password.as_ref());
            if b_unread {
                None
            } else {
                Some(ResolvedServer {
                    enabled: true,
                    host: b.host.clone(),
                    port: b.port,
                    tls: b.tls,
                    username: b.username.clone(),
                    password: b_pass.unwrap_or_default(),
                    connections: b.connections,
                })
            }
        });

        Ok(ResolvedUsenet {
            main: main_resolved,
            backup,
        })
    }

    pub fn resolve_for_test(
        &self,
        input: &UsenetServerInput,
        backup: bool,
    ) -> VResult<ResolvedServer> {
        Self::validate_input(input)?;
        let g = self.state.lock().unwrap();
        let password = match &input.password {
            Some(p) => p.clone(),
            None => {
                let stored = if backup {
                    g.stored.backup.as_ref()
                } else {
                    g.stored.main.as_ref()
                };
                let mem = if backup {
                    g.backup_memory_password.as_ref()
                } else {
                    g.main_memory_password.as_ref()
                };
                stored
                    .and_then(|s| Self::resolve_password(s, mem).0)
                    .unwrap_or_default()
            }
        };
        Ok(ResolvedServer {
            enabled: true,
            host: input.host.trim().to_string(),
            port: input.port,
            tls: input.tls,
            username: input.username.trim().to_string(),
            password,
            connections: input.connections,
        })
    }
}
