use crate::download::block_progress::advance_block;
use crate::download::paths::{meta_path_for, staging_path_for};
use crate::download::plan::{PlanRequest, plan_blocks, plan_download};
use crate::download::storage::{DownloadFile, SavedBlocks, read_json_file, write_atomic_json, write_compressed_json};
use crate::download::transfer::{
    DownloadHost, Meters, TransferController, clear_speeds, now_ms, recompute_http_aggregates,
    update_time_left,
};
use crate::error::{VResult, VelocityError};
use crate::settings::{can_seal_passwords, seal_secret, unseal_secret};
use crate::types::{
    DownloadNetwork, DownloadStateHeader, DownloadStatus, DownloadUpdate, HttpBlockState,
    HttpBlockStatus, HttpDownloadNetwork, HttpStreamStatus, NetworkInterfaceInfo, NetworkStatus,
    SPEED_HISTORY_SECONDS, TelegramAuthState, TelegramCredentials, TelegramDownloadHeader,
    TelegramMediaItem, TelegramMediaPage, TelegramMediaType, TelegramReaderState,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use grammers_client::client::LoginToken;
use grammers_client::media::{Downloadable, Media};
use grammers_client::tl;
use grammers_client::{Client, SenderPool, SignInError};
use grammers_mtsender::InvocationError;
use grammers_session::types::{
    ChannelState, DcOption, PeerAuth, PeerId, PeerInfo, UpdateState, UpdatesState,
};
use grammers_session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::{Mutex as AsyncMutex, watch};

const DEFAULT_DC: i32 = 2;
const PAGE_SIZE: usize = 40;
const TG_CHUNK_SIZE: i32 = 512 * 1024;
const DEFAULT_READERS: usize = 4;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredCreds {
    api_id: Option<i32>,
    sealed_api_hash: Option<String>,
    plain_api_hash: Option<String>,
    phone: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSessionData {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
    peer_infos: HashMap<PeerId, PeerInfo>,
    updates_state: UpdatesState,
}

impl Default for PersistedSessionData {
    fn default() -> Self {
        let defaults = SessionData::default();
        Self {
            home_dc: defaults.home_dc,
            dc_options: defaults.dc_options,
            peer_infos: defaults.peer_infos,
            updates_state: defaults.updates_state,
        }
    }
}

#[derive(Debug)]
enum SessionErr {
    Poisoned,
}
impl std::fmt::Display for SessionErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("telegram session lock poisoned")
    }
}
impl std::error::Error for SessionErr {}

struct JsonSession {
    path: PathBuf,
    data: Mutex<PersistedSessionData>,
}

impl JsonSession {
    fn load(path: PathBuf) -> Self {
        let loaded = std::fs::read(&path)
            .ok()
            .and_then(|bytes| {
                let raw_json = if can_seal_passwords() {
                    String::from_utf8(bytes)
                        .ok()
                        .and_then(|s| unseal_secret(&s))
                        .map(|s| s.into_bytes())
                } else {
                    Some(bytes)
                }?;
                serde_json::from_slice::<PersistedSessionData>(&raw_json).ok()
            })
            .unwrap_or_default();
        Self {
            path,
            data: Mutex::new(loaded),
        }
    }

    fn save(&self) {
        let snapshot = self.data.lock().ok().map(|g| g.clone());
        let Some(data) = snapshot else {
            return;
        };
        let Ok(json) = serde_json::to_string(&data) else {
            return;
        };
        let content = if can_seal_passwords() {
            seal_secret(&json).unwrap_or(json)
        } else {
            json
        };
        if let Some(parent) = self.path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.path.with_extension("tmp");
        if std::fs::write(&tmp, content.as_bytes()).is_ok() {
            let _ = std::fs::rename(&tmp, &self.path);
        }
    }

    fn clear(&self) {
        if let Ok(mut g) = self.data.lock() {
            *g = PersistedSessionData::default();
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

impl Session for JsonSession {
    type Error = SessionErr;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.data.lock().map_err(|_| SessionErr::Poisoned)?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            self.data.lock().map_err(|_| SessionErr::Poisoned)?.home_dc = dc_id;
            self.save();
            Ok(())
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self
            .data
            .lock()
            .map_err(|_| SessionErr::Poisoned)?
            .dc_options
            .get(&dc_id)
            .cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let opt = dc_option.clone();
        Box::pin(async move {
            self.data
                .lock()
                .map_err(|_| SessionErr::Poisoned)?
                .dc_options
                .insert(opt.id, opt);
            self.save();
            Ok(())
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .data
                .lock()
                .map_err(|_| SessionErr::Poisoned)?
                .peer_infos
                .get(&peer)
                .cloned())
        })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            {
                let mut g = self.data.lock().map_err(|_| SessionErr::Poisoned)?;
                g.peer_infos
                    .entry(peer.id())
                    .or_insert_with(|| peer.clone())
                    .extend_info(&peer);
            }
            self.save();
            Ok(())
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .data
                .lock()
                .map_err(|_| SessionErr::Poisoned)?
                .updates_state
                .clone())
        })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            {
                let mut data = self.data.lock().map_err(|_| SessionErr::Poisoned)?;
                match update {
                    UpdateState::All(s) => data.updates_state = s,
                    UpdateState::Primary { pts, date, seq } => {
                        data.updates_state.pts = pts;
                        data.updates_state.date = date;
                        data.updates_state.seq = seq;
                    }
                    UpdateState::Secondary { qts } => data.updates_state.qts = qts,
                    UpdateState::Channel { id, pts } => {
                        data.updates_state.channels.retain(|c| c.id != id);
                        data.updates_state.channels.push(ChannelState { id, pts });
                    }
                }
            }
            self.save();
            Ok(())
        })
    }
}

enum PendingLogin {
    None,
    PhoneCode(LoginToken),
    Password(grammers_client::client::PasswordToken),
}

struct ServiceInner {
    creds: StoredCreds,
    api_hash_mem: Option<String>,
    client: Option<Client>,
    runner_task: Option<tokio::task::JoinHandle<()>>,
    qr_task: Option<tokio::task::JoinHandle<()>>,
    pending_login: PendingLogin,
    state: TelegramAuthState,
}

type AuthListener = Arc<dyn Fn(TelegramAuthState) + Send + Sync>;

pub struct TelegramService {
    creds_path: PathBuf,
    session: Arc<JsonSession>,
    inner: AsyncMutex<ServiceInner>,
    auth_listeners: Mutex<Vec<AuthListener>>,
}

impl TelegramService {
    pub fn load(app_data_dir: &Path) -> Arc<Self> {
        let creds_path = app_data_dir.join("telegram.json");
        let session_path = app_data_dir.join("telegram-session.bin");
        let mut stored: StoredCreds = read_json_file(&creds_path).ok().flatten().unwrap_or_default();
        let bundled_id = option_env!("VELOCITY_TG_API_ID").and_then(|s| s.parse::<i32>().ok());
        let bundled_hash = option_env!("VELOCITY_TG_API_HASH")
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        let api_hash_mem = stored
            .sealed_api_hash
            .as_deref()
            .and_then(unseal_secret)
            .or_else(|| stored.plain_api_hash.clone());
        if stored.api_id.is_none() && bundled_id.is_some() {
            stored.api_id = bundled_id;
        }
        let has_own = stored.api_id.is_some() && api_hash_mem.is_some();
        let bundled = bundled_id.is_some() && bundled_hash.is_some();

        let state = TelegramAuthState {
            signed_in: false,
            bundled: bundled.then_some(true),
            has_own_keys: has_own.then_some(true),
            api_id: stored.api_id,
            phone: stored.phone.clone(),
            awaiting_code: false,
            awaiting_password: false,
            awaiting_qr: None,
            qr_data_url: None,
            user_name: None,
            error: None,
        };

        let svc = Arc::new(Self {
            creds_path,
            session: Arc::new(JsonSession::load(session_path)),
            inner: AsyncMutex::new(ServiceInner {
                creds: stored,
                api_hash_mem: api_hash_mem.or(bundled_hash),
                client: None,
                runner_task: None,
                qr_task: None,
                pending_login: PendingLogin::None,
                state,
            }),
            auth_listeners: Mutex::new(Vec::new()),
        });

        let svc_boot = svc.clone();
        tokio::spawn(async move {
            let _ = svc_boot.try_resume_session().await;
        });
        svc
    }

    pub fn on_auth_change(&self, cb: Arc<dyn Fn(TelegramAuthState) + Send + Sync>) {
        if let Ok(mut g) = self.auth_listeners.lock() {
            g.push(cb);
        }
    }

    fn emit_auth(&self, state: &TelegramAuthState) {
        if let Ok(g) = self.auth_listeners.lock() {
            for cb in g.iter() {
                cb(state.clone());
            }
        }
    }

    pub async fn auth_state(&self) -> TelegramAuthState {
        self.inner.lock().await.state.clone()
    }

    async fn ensure_client(&self) -> VResult<(Client, i32, String)> {
        let mut g = self.inner.lock().await;
        let Some(api_id) = g.creds.api_id else {
            return Err(VelocityError::Message(
                "Enter your Telegram API ID and API Hash first".into(),
            ));
        };
        let Some(api_hash) = g.api_hash_mem.clone().filter(|h| !h.is_empty()) else {
            return Err(VelocityError::Message(
                "Enter your Telegram API Hash first".into(),
            ));
        };
        if let Some(c) = &g.client {
            return Ok((c.clone(), api_id, api_hash));
        }

        let pool = SenderPool::new(self.session.clone(), api_id);
        let client = Client::new(pool.handle);
        let runner = pool.runner;
        let handle = tokio::spawn(async move {
            let _ = runner.run().await;
        });
        g.client = Some(client.clone());
        g.runner_task = Some(handle);
        Ok((client, api_id, api_hash))
    }

    async fn try_resume_session(&self) -> VResult<()> {
        let has_key = self
            .session
            .data
            .lock()
            .ok()
            .is_some_and(|d| d.dc_options.values().any(|o| o.auth_key.is_some()));
        if !has_key {
            return Ok(());
        }
        let Ok((client, _, _)) = self.ensure_client().await else {
            return Ok(());
        };
        if matches!(client.is_authorized().await, Ok(true)) {
            let user_name = Self::fetch_self_name(&client).await;
            let mut g = self.inner.lock().await;
            g.state.signed_in = true;
            g.state.awaiting_code = false;
            g.state.awaiting_password = false;
            g.state.awaiting_qr = None;
            g.state.qr_data_url = None;
            g.state.user_name = user_name;
            g.state.error = None;
            let st = g.state.clone();
            drop(g);
            self.emit_auth(&st);
        }
        Ok(())
    }

    async fn fetch_self_name(client: &Client) -> Option<String> {
        let users = client
            .invoke(&tl::functions::users::GetUsers {
                id: vec![tl::enums::InputUser::UserSelf],
            })
            .await
            .ok()?;
        let tl::enums::User::User(u) = users.into_iter().next()? else {
            return None;
        };
        let full = format!(
            "{} {}",
            u.first_name.as_deref().unwrap_or(""),
            u.last_name.as_deref().unwrap_or("")
        )
        .trim()
        .to_string();
        if !full.is_empty() {
            Some(full)
        } else {
            u.username.map(|n| format!("@{n}"))
        }
    }

    pub async fn set_credentials(&self, creds: TelegramCredentials) -> VResult<TelegramAuthState> {
        if creds.api_id <= 0 {
            return Err(VelocityError::Message("Enter a valid numeric Telegram API ID".into()));
        }
        if creds.api_hash.trim().is_empty() {
            return Err(VelocityError::Message("Enter a valid Telegram API Hash".into()));
        }
        let phone = creds.phone.trim().to_string();
        let hash = creds.api_hash.trim().to_string();
        let sealed = if can_seal_passwords() {
            seal_secret(&hash)
        } else {
            None
        };
        let stored = StoredCreds {
            api_id: Some(creds.api_id),
            sealed_api_hash: sealed.clone(),
            plain_api_hash: if sealed.is_none() {
                Some(hash.clone())
            } else {
                None
            },
            phone: (!phone.is_empty()).then_some(phone.clone()),
        };
        write_atomic_json(&self.creds_path, &stored)?;

        let mut g = self.inner.lock().await;
        if let Some(prev) = g.runner_task.take() {
            prev.abort();
        }
        g.client = None;
        g.creds = stored;
        g.api_hash_mem = Some(hash);
        g.state.api_id = Some(creds.api_id);
        g.state.has_own_keys = Some(true);
        g.state.phone = (!phone.is_empty()).then_some(phone);
        g.state.error = None;
        let st = g.state.clone();
        drop(g);
        self.emit_auth(&st);
        Ok(st)
    }

    pub async fn send_code(&self, phone_override: Option<String>) -> VResult<TelegramAuthState> {
        let (client, _, api_hash) = self.ensure_client().await?;
        let phone = {
            let g = self.inner.lock().await;
            phone_override
                .filter(|p| !p.trim().is_empty())
                .or_else(|| g.creds.phone.clone())
                .ok_or_else(|| VelocityError::Message("Enter your phone number".into()))?
        };
        let token = client
            .request_login_code(&phone, &api_hash)
            .await
            .map_err(|e| VelocityError::Message(format!("Telegram sign-in error: {e}")))?;

        let mut g = self.inner.lock().await;
        if let Some(q) = g.qr_task.take() {
            q.abort();
        }
        g.creds.phone = Some(phone.clone());
        let _ = write_atomic_json(&self.creds_path, &g.creds);
        g.pending_login = PendingLogin::PhoneCode(token);
        g.state.phone = Some(phone);
        g.state.awaiting_code = true;
        g.state.awaiting_password = false;
        g.state.awaiting_qr = None;
        g.state.qr_data_url = None;
        g.state.error = None;
        let st = g.state.clone();
        drop(g);
        self.emit_auth(&st);
        Ok(st)
    }

    pub async fn start_qr(self: &Arc<Self>) -> VResult<TelegramAuthState> {
        let (client, api_id, api_hash) = self.ensure_client().await?;
        {
            let mut g = self.inner.lock().await;
            if let Some(prev) = g.qr_task.take() {
                prev.abort();
            }
            g.state.awaiting_qr = Some(true);
            g.state.awaiting_code = false;
            g.state.error = None;
        }

        let res = client
            .invoke(&tl::functions::auth::ExportLoginToken {
                api_id,
                api_hash: api_hash.clone(),
                except_ids: vec![],
            })
            .await
            .map_err(|e| VelocityError::Message(format!("Telegram QR error: {e}")))?;

        match res {
            tl::enums::auth::LoginToken::Token(tok) => {
                let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&tok.token);
                let uri = format!("tg://login?token={b64}");
                let svg = qrcode::QrCode::new(uri.as_bytes())
                    .map(|code| {
                        code.render::<qrcode::render::svg::Color>()
                            .min_dimensions(220, 220)
                            .quiet_zone(true)
                            .build()
                    })
                    .unwrap_or_default();
                let data_url = format!(
                    "data:image/svg+xml;base64,{}",
                    STANDARD.encode(svg.as_bytes())
                );
                {
                    let mut g = self.inner.lock().await;
                    g.state.qr_data_url = Some(data_url);
                    let st = g.state.clone();
                    self.emit_auth(&st);
                }

                let me = self.clone();
                let expires = tok.expires;
                let handle = tokio::spawn(async move {
                    let deadline = tokio::time::Instant::now()
                        + std::time::Duration::from_secs(((expires - (now_ms() / 1000) as i32).max(15)) as u64);
                    while tokio::time::Instant::now() < deadline {
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                        let r = client
                            .invoke(&tl::functions::auth::ExportLoginToken {
                                api_id,
                                api_hash: api_hash.clone(),
                                except_ids: vec![],
                            })
                            .await;
                        match r {
                            Ok(tl::enums::auth::LoginToken::Success(succ)) => {
                                if let tl::enums::auth::Authorization::Authorization(auth) =
                                    succ.authorization
                                {
                                    me.complete_raw_auth(&client, auth).await;
                                }
                                break;
                            }
                            Ok(tl::enums::auth::LoginToken::MigrateTo(mig)) => {
                                let imp = client
                                    .invoke_in_dc(
                                        mig.dc_id,
                                        &tl::functions::auth::ImportLoginToken {
                                            token: mig.token,
                                        },
                                    )
                                    .await;
                                if let Ok(tl::enums::auth::LoginToken::Success(succ)) = imp
                                    && let tl::enums::auth::Authorization::Authorization(auth) =
                                        succ.authorization
                                {
                                    me.complete_raw_auth(&client, auth).await;
                                }
                                break;
                            }
                            Ok(tl::enums::auth::LoginToken::Token(_)) => continue,
                            Err(InvocationError::Rpc(rpc))
                                if rpc.name == "SESSION_PASSWORD_NEEDED" =>
                            {
                                if let Ok(tl::enums::account::Password::Password(pwd)) =
                                    client.invoke(&tl::functions::account::GetPassword {}).await
                                {
                                    let tok = grammers_client::client::PasswordToken::new(pwd);
                                    let mut g = me.inner.lock().await;
                                    g.pending_login = PendingLogin::Password(tok);
                                    g.state.awaiting_password = true;
                                    g.state.awaiting_qr = None;
                                    g.state.qr_data_url = None;
                                    let st = g.state.clone();
                                    drop(g);
                                    me.emit_auth(&st);
                                }
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                });
                let mut g = self.inner.lock().await;
                g.qr_task = Some(handle);
                Ok(g.state.clone())
            }
            tl::enums::auth::LoginToken::Success(succ) => {
                if let tl::enums::auth::Authorization::Authorization(auth) = succ.authorization {
                    self.complete_raw_auth(&client, auth).await;
                }
                Ok(self.inner.lock().await.state.clone())
            }
            tl::enums::auth::LoginToken::MigrateTo(_) => {
                Err(VelocityError::Message("Telegram requested DC migration during QR login".into()))
            }
        }
    }

    async fn complete_raw_auth(&self, client: &Client, auth: tl::types::auth::Authorization) {
        if let tl::enums::User::User(ref u) = auth.user {
            let _ = self
                .session
                .cache_peer(PeerInfo::User {
                    id: u.id,
                    auth: u.access_hash.map(PeerAuth::from_hash),
                    bot: Some(u.bot),
                    is_self: Some(true),
                })
                .await;
        }
        let user_name = Self::fetch_self_name(client).await;
        let mut g = self.inner.lock().await;
        g.pending_login = PendingLogin::None;
        g.state.signed_in = true;
        g.state.awaiting_code = false;
        g.state.awaiting_password = false;
        g.state.awaiting_qr = None;
        g.state.qr_data_url = None;
        g.state.user_name = user_name;
        g.state.error = None;
        let st = g.state.clone();
        drop(g);
        self.emit_auth(&st);
    }

    pub async fn submit_code(&self, code: &str) -> VResult<TelegramAuthState> {
        let (client, token) = {
            let mut g = self.inner.lock().await;
            let client = g
                .client
                .clone()
                .ok_or_else(|| VelocityError::Message("Request a login code first".into()))?;
            let PendingLogin::PhoneCode(tok) =
                std::mem::replace(&mut g.pending_login, PendingLogin::None)
            else {
                return Err(VelocityError::Message("No login code pending".into()));
            };
            (client, tok)
        };

        match client.sign_in(&token, code.trim()).await {
            Ok(user) => {
                let name = Self::fetch_self_name(&client)
                    .await
                    .or_else(|| user.username().map(|u| format!("@{u}")));
                let mut g = self.inner.lock().await;
                g.state.signed_in = true;
                g.state.awaiting_code = false;
                g.state.awaiting_password = false;
                g.state.user_name = name;
                g.state.error = None;
                let st = g.state.clone();
                drop(g);
                self.emit_auth(&st);
                Ok(st)
            }
            Err(SignInError::PasswordRequired(pw_tok)) => {
                let mut g = self.inner.lock().await;
                g.pending_login = PendingLogin::Password(pw_tok);
                g.state.awaiting_code = false;
                g.state.awaiting_password = true;
                g.state.error = None;
                let st = g.state.clone();
                drop(g);
                self.emit_auth(&st);
                Ok(st)
            }
            Err(SignInError::InvalidCode) => {
                let mut g = self.inner.lock().await;
                g.pending_login = PendingLogin::PhoneCode(token);
                g.state.error = Some("That login code is incorrect. Try again.".into());
                let st = g.state.clone();
                drop(g);
                self.emit_auth(&st);
                Err(VelocityError::Message("That login code is incorrect.".into()))
            }
            Err(e) => Err(VelocityError::Message(format!("Telegram sign-in failed: {e}"))),
        }
    }

    pub async fn submit_password(&self, password: &str) -> VResult<TelegramAuthState> {
        let (client, token) = {
            let mut g = self.inner.lock().await;
            let client = g
                .client
                .clone()
                .ok_or_else(|| VelocityError::Message("Telegram client is not connected".into()))?;
            let PendingLogin::Password(tok) =
                std::mem::replace(&mut g.pending_login, PendingLogin::None)
            else {
                return Err(VelocityError::Message("No 2FA password prompt pending".into()));
            };
            (client, tok)
        };

        match client.check_password(token, password).await {
            Ok(user) => {
                let name = Self::fetch_self_name(&client)
                    .await
                    .or_else(|| user.username().map(|u| format!("@{u}")));
                let mut g = self.inner.lock().await;
                g.state.signed_in = true;
                g.state.awaiting_password = false;
                g.state.user_name = name;
                g.state.error = None;
                let st = g.state.clone();
                drop(g);
                self.emit_auth(&st);
                Ok(st)
            }
            Err(SignInError::InvalidPassword(retry_tok)) => {
                let mut g = self.inner.lock().await;
                g.pending_login = PendingLogin::Password(retry_tok);
                g.state.error = Some("Incorrect two-step verification password".into());
                let st = g.state.clone();
                drop(g);
                self.emit_auth(&st);
                Err(VelocityError::Message(
                    "Incorrect two-step verification password".into(),
                ))
            }
            Err(e) => Err(VelocityError::Message(format!("Telegram 2FA failed: {e}"))),
        }
    }

    pub async fn sign_out(&self) -> VResult<TelegramAuthState> {
        let mut g = self.inner.lock().await;
        if let Some(q) = g.qr_task.take() {
            q.abort();
        }
        if let Some(c) = g.client.take() {
            let _ = c.sign_out().await;
            c.disconnect();
        }
        if let Some(r) = g.runner_task.take() {
            r.abort();
        }
        self.session.clear();
        g.pending_login = PendingLogin::None;
        g.state.signed_in = false;
        g.state.awaiting_code = false;
        g.state.awaiting_password = false;
        g.state.awaiting_qr = None;
        g.state.qr_data_url = None;
        g.state.user_name = None;
        g.state.error = None;
        let st = g.state.clone();
        drop(g);
        self.emit_auth(&st);
        Ok(st)
    }

    pub async fn list_media(&self, offset_id: Option<i32>) -> VResult<TelegramMediaPage> {
        let (client, _, _) = self.ensure_client().await?;
        let peer = PeerId::self_user().to_ambient_ref();
        let mut iter = client.iter_messages(peer).limit(PAGE_SIZE);
        if let Some(off) = offset_id {
            iter = iter.offset_id(off);
        }

        let mut items = Vec::new();
        let mut last_id = None;
        let mut count = 0usize;
        while let Some(msg) = iter
            .next()
            .await
            .map_err(|e| VelocityError::Message(format!("Telegram load error: {e}")))?
        {
            count += 1;
            last_id = Some(msg.id());
            if let Some(item) = Self::extract_media_item(&msg) {
                items.push(item);
            }
        }
        Ok(TelegramMediaPage {
            items,
            next_offset_id: if count >= PAGE_SIZE { last_id } else { None },
            exhausted: count < PAGE_SIZE,
        })
    }

    fn extract_media_item(msg: &grammers_client::message::Message) -> Option<TelegramMediaItem> {
        let media = msg.media()?;
        match media {
            Media::Document(doc) => {
                let total_bytes = doc.size()? as u64;
                if total_bytes == 0 {
                    return None;
                }
                let mime = doc
                    .mime_type()
                    .unwrap_or("application/octet-stream")
                    .to_string();
                let (media_type, width, height) = Self::classify_doc(&doc, &mime);
                let file_name = doc
                    .name()
                    .filter(|s| !s.trim().is_empty())
                    .map(ToString::to_string)
                    .unwrap_or_else(|| format!("telegram_{}", msg.id()));
                Some(TelegramMediaItem {
                    message_id: msg.id(),
                    media_type,
                    file_name,
                    mime_type: mime,
                    total_bytes,
                    width,
                    height,
                    date: msg.date().as_second(),
                    thumbnail: None,
                })
            }
            Media::Photo(photo) => {
                let total_bytes = photo.size()? as u64;
                if total_bytes == 0 {
                    return None;
                }
                Some(TelegramMediaItem {
                    message_id: msg.id(),
                    media_type: TelegramMediaType::Photo,
                    file_name: format!("photo_{}.jpg", msg.id()),
                    mime_type: "image/jpeg".to_string(),
                    total_bytes,
                    width: None,
                    height: None,
                    date: msg.date().as_second(),
                    thumbnail: None,
                })
            }
            _ => None,
        }
    }

    fn classify_doc(
        doc: &grammers_client::media::Document,
        mime: &str,
    ) -> (TelegramMediaType, Option<u32>, Option<u32>) {
        let mut kind = TelegramMediaType::Document;
        let mut w = None;
        let mut h = None;
        if let Some(tl::enums::Document::Document(raw)) = &doc.raw.document {
            for attr in &raw.attributes {
                match attr {
                    tl::enums::DocumentAttribute::Video(v) => {
                        w = Some(v.w.max(0) as u32);
                        h = Some(v.h.max(0) as u32);
                        if mime.contains("gif") {
                            kind = TelegramMediaType::Animation;
                        } else {
                            kind = TelegramMediaType::Video;
                        }
                    }
                    tl::enums::DocumentAttribute::Audio(a) => {
                        kind = if a.voice {
                            TelegramMediaType::Voice
                        } else {
                            TelegramMediaType::Audio
                        };
                    }
                    tl::enums::DocumentAttribute::Animated => {
                        kind = TelegramMediaType::Animation;
                    }
                    tl::enums::DocumentAttribute::Sticker(_) => {
                        kind = TelegramMediaType::Sticker;
                    }
                    tl::enums::DocumentAttribute::ImageSize(img) => {
                        w = Some(img.w.max(0) as u32);
                        h = Some(img.h.max(0) as u32);
                    }
                    _ => {}
                }
            }
        }
        (kind, w, h)
    }

    pub async fn get_download_media(&self, message_id: i32) -> VResult<(Client, Media)> {
        let (client, _, _) = self.ensure_client().await?;
        let peer = PeerId::self_user().to_ambient_ref();
        let mut msgs = client
            .get_messages_by_id(peer, &[message_id])
            .await
            .map_err(|e| VelocityError::Message(format!("Telegram fetch error: {e}")))?;
        let msg = msgs
            .pop()
            .flatten()
            .ok_or_else(|| VelocityError::Message("Telegram message not found".into()))?;
        let media = msg
            .media()
            .ok_or_else(|| VelocityError::Message("Telegram message has no downloadable file".into()))?;
        Ok((client, media))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedTelegramMeta {
    pub message_id: i32,
    pub blocks: SavedBlocks,
}

struct Inner {
    header: TelegramDownloadHeader,
    blocks: Vec<HttpBlockState>,
    meters: Meters,
    last_tick_ms: i64,
    message_id: i32,
    run_id: u64,
    seq: u64,
    publishing: bool,
    run_cancel: Option<watch::Sender<bool>>,
}

pub struct TelegramTransfer {
    host: Arc<dyn DownloadHost>,
    tg: Arc<TelegramService>,
    file: DownloadFile,
    destination_path: PathBuf,
    meta_path: PathBuf,
    inner: Mutex<Inner>,
}

impl TelegramTransfer {
    pub fn new(
        host: Arc<dyn DownloadHost>,
        tg: Arc<TelegramService>,
        header: TelegramDownloadHeader,
        message_id: i32,
        restored_blocks: Option<Vec<HttpBlockState>>,
    ) -> Arc<Self> {
        let dest = PathBuf::from(&header.destination_path);
        let staging = staging_path_for(&dest);
        let meta = meta_path_for(&dest);
        let blocks = restored_blocks.unwrap_or_else(|| {
            plan_blocks(header.total_bytes, header.block_size_bytes)
        });
        let now = now_ms();

        Arc::new(Self {
            host,
            tg,
            file: DownloadFile::new(staging),
            destination_path: dest,
            meta_path: meta,
            inner: Mutex::new(Inner {
                header,
                blocks,
                meters: Meters::default(),
                last_tick_ms: now,
                message_id,
                run_id: 0,
                seq: 1,
                publishing: false,
                run_cancel: None,
            }),
        })
    }

    pub fn plan_tg_blocks(total_bytes: u64) -> (u64, Vec<HttpBlockState>) {
        let plan = plan_download(&PlanRequest {
            total_bytes,
            splittable: true,
            network_count: 1,
            max_block_bytes: Some(4 * 1024 * 1024),
        });
        let blocks = plan_blocks(total_bytes, plan.block_size_bytes);
        (plan.block_size_bytes, blocks)
    }

    pub fn save_checkpoint(&self) {
        let (path, meta) = {
            let g = self.inner.lock().unwrap();
            (
                self.meta_path.clone(),
                SavedTelegramMeta {
                    message_id: g.message_id,
                    blocks: SavedBlocks::from_http(&g.blocks),
                },
            )
        };
        let _ = write_compressed_json(&path, &meta);
    }

    pub fn start(self: &Arc<Self>) {
        let (run_id, mut cancel_rx, id, staging_path, readers_n, net_id) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.run_id += 1;
            let run_id = g.run_id;
            let (tx, rx) = watch::channel(false);
            g.run_cancel = Some(tx);
            g.header.status = DownloadStatus::Downloading;
            g.header.error = None;
            g.last_tick_ms = now_ms();
            g.publishing = false;
            g.header.readers.clear();

            for b in &mut g.blocks {
                if b.status == HttpBlockStatus::Downloading {
                    b.status = HttpBlockStatus::Pending;
                }
            }

            let pending = g
                .blocks
                .iter()
                .filter(|b| b.status == HttpBlockStatus::Pending)
                .count();
            if pending == 0 && !g.blocks.is_empty() {
                g.publishing = true;
                let units = g.blocks.len();
                drop(g);
                let me = self.clone();
                tokio::spawn(async move {
                    me.finish(units).await;
                });
                return;
            }

            let net_id = g
                .header
                .networks
                .iter()
                .find(|n| n.enabled())
                .map(|n| n.id().to_string())
                .unwrap_or_else(|| "telegram".to_string());
            let readers_n = DEFAULT_READERS.min(pending).max(1);
            for rid in 1..=readers_n as u32 {
                g.header.readers.push(TelegramReaderState {
                    id: rid,
                    interface_id: net_id.clone(),
                    bytes_downloaded: 0,
                    speed_bytes_per_sec: 0.0,
                    status: HttpStreamStatus::Pending,
                    current_block_index: None,
                });
            }
            g.header.peak_readers = g.header.peak_readers.max(g.header.readers.len());
            g.seq += 1;
            (
                run_id,
                rx,
                g.header.id.clone(),
                self.file.path.clone(),
                readers_n,
                net_id,
            )
        };

        if let Some(parent) = staging_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if !staging_path.exists() {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&staging_path);
        }

        let me = self.clone();
        let run_cancel_rx = cancel_rx.clone();
        tokio::spawn(async move {
            me.run_download(run_id, run_cancel_rx, readers_n, &net_id).await;
        });

        let me_tick = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_millis(250));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut tick_count = 0u64;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() { break; }
                    }
                }
                if *cancel_rx.borrow() {
                    break;
                }
                tick_count += 1;
                me_tick.on_tick(run_id, tick_count).await;
            }
        });
        self.host.schedule_update(&id);
    }

    async fn run_download(
        self: &Arc<Self>,
        run_id: u64,
        cancel_rx: watch::Receiver<bool>,
        readers_n: usize,
        net_id: &str,
    ) {
        let message_id = self.inner.lock().unwrap().message_id;
        let (client, media) = match self.tg.get_download_media(message_id).await {
            Ok(pair) => pair,
            Err(e) => {
                self.fail_terminal(&e.to_string());
                return;
            }
        };

        let Some(location) = media.to_raw_input_location() else {
            self.fail_terminal("This Telegram media has no downloadable location");
            return;
        };
        let dc_id = media.dc_id().unwrap_or(DEFAULT_DC);

        let mut handles = Vec::with_capacity(readers_n);
        for rid in 1..=readers_n as u32 {
            let me = self.clone();
            let client = client.clone();
            let location = location.clone();
            let mut rx = cancel_rx.clone();
            let nid = net_id.to_string();
            handles.push(tokio::spawn(async move {
                let mut cur_dc = dc_id;
                loop {
                    if *rx.borrow() {
                        break;
                    }
                    let next_block = {
                        let mut g = me.inner.lock().unwrap();
                        if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                            break;
                        }
                        let found = g
                            .blocks
                            .iter()
                            .position(|b| b.status == HttpBlockStatus::Pending);
                        let Some(idx) = found else {
                            if let Some(r) = g.header.readers.iter_mut().find(|r| r.id == rid) {
                                r.status = HttpStreamStatus::Completed;
                                r.current_block_index = None;
                            }
                            break;
                        };
                        g.blocks[idx].status = HttpBlockStatus::Downloading;
                        g.blocks[idx].interface_id = Some(nid.clone());
                        if let Some(r) = g.header.readers.iter_mut().find(|r| r.id == rid) {
                            r.status = HttpStreamStatus::Downloading;
                            r.current_block_index = Some(idx);
                        }
                        let b = &g.blocks[idx];
                        let len = b.range_end.map_or(0, |e| e - b.range_start + 1);
                        (idx, b.range_start, len, b.bytes_downloaded)
                    };

                    let (block_idx, block_start, block_len, mut done_in_block) = next_block;
                    while done_in_block < block_len {
                        if *rx.borrow() {
                            break;
                        }
                        let req_offset = block_start + done_in_block;
                        let req = tl::functions::upload::GetFile {
                            precise: true,
                            cdn_supported: false,
                            location: location.clone(),
                            offset: req_offset as i64,
                            limit: TG_CHUNK_SIZE,
                        };
                        let res = tokio::select! {
                            r = client.invoke_in_dc(cur_dc, &req) => Some(r),
                            _ = rx.changed() => None,
                        };
                        let Some(res) = res else {
                            break;
                        };
                        match res {
                            Ok(tl::enums::upload::File::File(f)) => {
                                let remaining = (block_len - done_in_block) as usize;
                                let take = f.bytes.len().min(remaining);
                                if take == 0 {
                                    break;
                                }
                                let chunk = f.bytes[..take].to_vec();
                                let file = me.file.clone();
                                match tokio::task::spawn_blocking(move || {
                                    file.write_at(req_offset, &chunk)
                                })
                                .await
                                {
                                    Ok(Ok(())) => {
                                        done_in_block += take as u64;
                                        let wait = me.host.limits().take(&nid, take as u64);
                                        {
                                            let mut g = me.inner.lock().unwrap();
                                            let gained = advance_block(
                                                &mut g.blocks[block_idx],
                                                &nid,
                                                done_in_block,
                                            );
                                            if g.blocks[block_idx].bytes_downloaded >= block_len {
                                                g.blocks[block_idx].status =
                                                    HttpBlockStatus::Completed;
                                            }
                                            g.meters.add(rid, &nid, take as u64);
                                            if let Some(r) =
                                                g.header.readers.iter_mut().find(|r| r.id == rid)
                                            {
                                                r.bytes_downloaded += gained;
                                            }
                                            let blocks_c = g.blocks.clone();
                                            let mut hdr =
                                                DownloadStateHeader::Telegram(g.header.clone());
                                            recompute_http_aggregates(&mut hdr, &blocks_c);
                                            if let DownloadStateHeader::Telegram(h) = hdr {
                                                g.header = h;
                                            }
                                        }
                                        if wait > 0 {
                                            tokio::time::sleep(std::time::Duration::from_millis(wait))
                                                .await;
                                        }
                                    }
                                    Ok(Err(e)) => {
                                        me.fail_terminal(&e.to_string());
                                        return;
                                    }
                                    Err(e) => {
                                        me.fail_terminal(&format!("Disk write error: {e}"));
                                        return;
                                    }
                                }
                            }
                            Ok(tl::enums::upload::File::CdnRedirect(_)) => {
                                me.fail_terminal("Telegram returned unsupported CDN redirect");
                                return;
                            }
                            Err(InvocationError::Rpc(rpc)) if rpc.code == 303 => {
                                if let Some(new_dc) = rpc.value {
                                    cur_dc = new_dc as i32;
                                    continue;
                                }
                                me.fail_terminal(&format!("Telegram DC error: {rpc}"));
                                return;
                            }
                            Err(e) => {
                                let mut g = me.inner.lock().unwrap();
                                if g.blocks[block_idx].status == HttpBlockStatus::Downloading {
                                    g.blocks[block_idx].status = HttpBlockStatus::Pending;
                                }
                                drop(g);
                                me.fail_terminal(&format!("Telegram download error: {e}"));
                                return;
                            }
                        }
                    }
                }
            }));
        }

        for h in handles {
            let _ = h.await;
        }
    }

    async fn on_tick(self: &Arc<Self>, run_id: u64, tick_count: u64) {
        let (id, done, units) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return;
            }
            let now = now_ms();
            let elapsed = ((now - g.last_tick_ms).max(10) as f64) / 1000.0;
            g.last_tick_ms = now;

            for i in 0..g.header.readers.len() {
                let rid = g.header.readers[i].id;
                let spd = g.meters.connections.entry(rid).or_default().read(now);
                g.header.readers[i].speed_bytes_per_sec = spd;
            }
            let mut total_spd = 0.0f64;
            let net_ids: Vec<String> = g.header.networks.iter().map(|n| n.id().to_string()).collect();
            for nid in net_ids {
                let spd = g.meters.networks.entry(nid.clone()).or_default().read(now);
                if let Some(n) = g.header.networks.iter_mut().find(|n| n.id() == nid) {
                    n.set_speed(spd);
                }
                total_spd += spd;
            }
            g.header.speed_bytes_per_sec = total_spd;

            if tick_count.is_multiple_of(4) {
                let peak = g.header.peak_speed_bytes_per_sec.unwrap_or(0.0);
                g.header.peak_speed_bytes_per_sec = Some(peak.max(total_spd));
                let net_speeds: Vec<(String, f64)> = g
                    .header
                    .networks
                    .iter()
                    .map(|n| (n.id().to_string(), n.speed_bytes_per_sec()))
                    .collect();
                let hist = g.header.speed_history.get_or_insert_with(HashMap::new);
                for (nid, spd) in net_speeds {
                    let arr = hist.entry(nid).or_default();
                    arr.push(spd);
                    if arr.len() > SPEED_HISTORY_SECONDS {
                        let ex = arr.len() - SPEED_HISTORY_SECONDS;
                        arr.drain(0..ex);
                    }
                }
            }

            let mut hdr = DownloadStateHeader::Telegram(g.header.clone());
            update_time_left(&mut hdr, elapsed);
            if let DownloadStateHeader::Telegram(h) = hdr {
                g.header = h;
            }

            let done = !g.blocks.is_empty()
                && g.blocks
                    .iter()
                    .all(|b| b.status == HttpBlockStatus::Completed)
                && !g.publishing;
            if done {
                g.publishing = true;
            }
            g.seq += 1;
            (g.header.id.clone(), done, g.blocks.len())
        };

        if tick_count.is_multiple_of(8) {
            self.save_checkpoint();
        }
        self.host.schedule_update(&id);
        if done {
            self.finish(units).await;
        }
    }

    async fn finish(self: &Arc<Self>, units: usize) {
        let (id, total_bytes, dest, meta_path) = {
            let g = self.inner.lock().unwrap();
            (
                g.header.id.clone(),
                g.header.total_bytes,
                self.destination_path.clone(),
                self.meta_path.clone(),
            )
        };
        let file = self.file.clone();
        let host = self.host.clone();
        let dl_id = id.clone();
        let res = tokio::task::spawn_blocking(move || {
            file.publish(&dest, total_bytes, |cand| {
                host.before_publish(&dl_id, cand);
                Ok(())
            })
        })
        .await;

        match res {
            Ok(Ok(final_path)) => {
                let _ = std::fs::remove_file(&meta_path);
                {
                    let mut g = self.inner.lock().unwrap();
                    if let Some(c) = g.run_cancel.take() {
                        let _ = c.send(true);
                    }
                    g.header.destination_path = final_path.to_string_lossy().into_owned();
                    g.header.file_name = final_path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| g.header.file_name.clone());
                    g.header.status = DownloadStatus::Completed;
                    g.header.completed_at = Some(now_ms());
                    let mut hdr = DownloadStateHeader::Telegram(g.header.clone());
                    clear_speeds(&mut hdr);
                    if let DownloadStateHeader::Telegram(h) = hdr {
                        g.header = h;
                    }
                    g.seq += 1;
                }
                self.host.on_completed(&id, units, None);
            }
            Ok(Err(e)) => self.fail_terminal(&e.to_string()),
            Err(e) => self.fail_terminal(&format!("Publish error: {e}")),
        }
    }

    fn fail_terminal(&self, msg: &str) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Error;
            g.header.error = Some(msg.to_string());
            let mut hdr = DownloadStateHeader::Telegram(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Telegram(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.save_checkpoint();
        self.host.on_failed(&id, msg.to_string(), true);
    }
}

impl TransferController for TelegramTransfer {
    fn snapshot(&self) -> DownloadUpdate {
        let g = self.inner.lock().unwrap();
        DownloadUpdate::Telegram {
            seq: g.seq,
            state: DownloadStateHeader::Telegram(g.header.clone()),
            blocks: g.blocks.clone(),
        }
    }

    fn header(&self) -> DownloadStateHeader {
        DownloadStateHeader::Telegram(self.inner.lock().unwrap().header.clone())
    }

    fn pause(&self) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Paused;
            g.header.paused_at = Some(now_ms());
            for b in &mut g.blocks {
                if b.status == HttpBlockStatus::Downloading {
                    b.status = HttpBlockStatus::Pending;
                }
            }
            let mut hdr = DownloadStateHeader::Telegram(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Telegram(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.save_checkpoint();
        self.host.schedule_update(&id);
    }

    fn cancel(&self) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Cancelled;
            let mut hdr = DownloadStateHeader::Telegram(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Telegram(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        let _ = self.file.discard();
        let _ = std::fs::remove_file(&self.meta_path);
        self.host.schedule_update(&id);
    }

    fn resume(&self) {
        let now = now_ms();
        let mut g = self.inner.lock().unwrap();
        if let Some(paused) = g.header.paused_at.take() {
            let acc = g.header.total_paused_ms.unwrap_or(0);
            g.header.total_paused_ms = Some(acc + (now - paused).max(0));
        }
    }

    fn set_networks(&self, networks: Vec<DownloadNetwork>) {
        let mut g = self.inner.lock().unwrap();
        g.header.networks = networks;
        g.seq += 1;
    }

    fn system_resumed(&self) {}

    fn wake_networks(&self, _ids: &[String]) {}
}

pub fn make_telegram_network(iface: Option<&NetworkInterfaceInfo>) -> DownloadNetwork {
    match iface {
        Some(i) => DownloadNetwork::Telegram(HttpDownloadNetwork {
            id: i.id.clone(),
            label: i.display_name.clone(),
            kind: i.kind,
            enabled: true,
            status: NetworkStatus::On,
            error: None,
            bytes_downloaded: 0,
            speed_bytes_per_sec: 0.0,
            retries: 0,
        }),
        None => DownloadNetwork::Telegram(HttpDownloadNetwork {
            id: "telegram".into(),
            label: "Telegram".into(),
            kind: crate::types::NetworkInterfaceKind::Other,
            enabled: true,
            status: NetworkStatus::On,
            error: None,
            bytes_downloaded: 0,
            speed_bytes_per_sec: 0.0,
            retries: 0,
        }),
    }
}
