use std::sync::Arc;
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_mtsender::{SenderPool, UpdatesConfiguration};
use grammers_tl_types as tl;
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};

use crate::config::Config;
use crate::inbox::{Inbox, Source};
use crate::session::FileSession;
use crate::transport::{Params, Transport, TransportError};

struct ReceiverMetrics {
    cloud: bool,
    try_cloud: bool,
    polls: u64,
    last_poll: Option<Instant>,
    cloud_error: Option<String>,
    direct_error: Option<String>,
    direct_ready: bool,
}

pub struct Receiver {
    pub config: Config,
    pub transport: Arc<Transport>,
    http: reqwest::Client,
    inbox: std::sync::Mutex<Inbox>,
    poll_lock: AsyncMutex<()>,
    metrics: std::sync::Mutex<ReceiverMetrics>,
    direct_ready_notify: Notify,
}

impl Receiver {
    pub fn new(config: Config, inbox: Inbox) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))?;

        let transport = Arc::new(Transport::new(config.bot_id, config.allow_from.clone()));
        Ok(Self {
            config,
            transport,
            http,
            inbox: std::sync::Mutex::new(inbox),
            poll_lock: AsyncMutex::new(()),
            metrics: std::sync::Mutex::new(ReceiverMetrics {
                cloud: false,
                try_cloud: false,
                polls: 0,
                last_poll: None,
                cloud_error: None,
                direct_error: None,
                direct_ready: false,
            }),
            direct_ready_notify: Notify::new(),
        })
    }

    pub fn is_cloud(&self) -> bool {
        self.metrics.lock().unwrap().cloud
    }

    pub fn is_cloud_or_trying(&self) -> bool {
        let m = self.metrics.lock().unwrap();
        m.cloud || m.try_cloud
    }

    pub fn set_cloud_state(&self, cloud: bool, try_cloud: bool) {
        let mut m = self.metrics.lock().unwrap();
        m.cloud = cloud;
        m.try_cloud = try_cloud;
    }

    pub async fn wait_direct_ready(&self, timeout: Duration) -> bool {
        let notified = self.direct_ready_notify.notified();
        if self.metrics.lock().unwrap().direct_ready && self.transport.is_connected() {
            return true;
        }
        let _ = tokio::time::timeout(timeout, notified).await;
        self.metrics.lock().unwrap().direct_ready && self.transport.is_connected()
    }

    pub async fn run_probe_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            if !self.is_cloud_or_trying() {
                self.probe_once().await;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(45)) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }

    pub async fn probe_once(&self) {
        let url = self.config.cloud_bot_url("getMe");
        let resp = self
            .http
            .post(&url)
            .timeout(Duration::from_secs(20))
            .send()
            .await;

        match resp {
            Ok(res) => {
                let status = res.status();
                if status.is_success() {
                    match res.json::<Value>().await {
                        Ok(body) => {
                            let id = body
                                .get("result")
                                .and_then(|r| r.get("id"))
                                .and_then(Value::as_i64);
                            let ok = id == Some(self.config.bot_id);
                            let mut m = self.metrics.lock().unwrap();
                            m.try_cloud = ok;
                            m.cloud_error = if ok {
                                None
                            } else {
                                Some("UnexpectedBotId".to_string())
                            };
                        }
                        Err(e) => {
                            let mut m = self.metrics.lock().unwrap();
                            m.try_cloud = false;
                            m.cloud_error = Some(reqwest_error_label(&e));
                        }
                    }
                } else {
                    let mut m = self.metrics.lock().unwrap();
                    m.try_cloud = false;
                    m.cloud_error = Some(status.as_u16().to_string());
                }
            }
            Err(e) => {
                let mut m = self.metrics.lock().unwrap();
                m.try_cloud = false;
                m.cloud_error = Some(reqwest_error_label(&e));
            }
        }
    }

    pub async fn poll(&self, params: &Params) -> Result<Value, TransportError> {
        let Ok(_guard) = self.poll_lock.try_lock() else {
            return Ok(Value::Array(Vec::new()));
        };

        {
            let mut m = self.metrics.lock().unwrap();
            m.polls += 1;
            m.last_poll = Some(Instant::now());
        }

        let ack_offset = params.get_i64("offset").unwrap_or(0);
        let (pending_result, cloud_offset, direct_offset) = {
            let mut box_ = self.inbox.lock().unwrap();
            box_.ack(ack_offset)
                .map_err(|e| TransportError::Unavailable(format!("sqlite ack failed: {e}")))?;
            if box_.has_pending() {
                (Some(box_.result()), 0, 0)
            } else {
                (None, box_.cloud_offset(), box_.direct_offset())
            }
        };
        if let Some(pending) = pending_result {
            return Ok(Value::Array(pending));
        }

        let mut seconds = params.get_i64("timeout").unwrap_or(0).clamp(0, 22) as u64;
        let (is_cloud, is_try_cloud) = {
            let m = self.metrics.lock().unwrap();
            (m.cloud, m.try_cloud)
        };

        if is_cloud || is_try_cloud {
            let req_timeout = if is_cloud { seconds } else { 0 };
            let url = self.config.cloud_bot_url("getUpdates");
            let form = [
                ("offset", cloud_offset.to_string()),
                ("timeout", req_timeout.to_string()),
                ("limit", "60".to_string()),
            ];
            let cloud_res = self
                .http
                .post(&url)
                .form(&form)
                .timeout(Duration::from_secs(req_timeout + 20))
                .send()
                .await;

            match cloud_res {
                Ok(res) if res.status().is_success() => match res.json::<Value>().await {
                    Ok(body) => {
                        if let Some(updates) = body.get("result").and_then(Value::as_array) {
                            let result = {
                                let mut box_ = self.inbox.lock().unwrap();
                                box_.offer(
                                    Source::Cloud,
                                    updates.clone(),
                                    &self.config.allow_from,
                                )
                                .map_err(TransportError::Unavailable)?;
                                box_.result()
                            };
                            {
                                let mut m = self.metrics.lock().unwrap();
                                m.cloud = true;
                                m.try_cloud = false;
                                m.cloud_error = None;
                            }
                            return Ok(Value::Array(result));
                        } else {
                            let mut m = self.metrics.lock().unwrap();
                            m.cloud_error = Some("ValueError".to_string());
                            m.cloud = false;
                            m.try_cloud = false;
                            seconds = 0;
                        }
                    }
                    Err(e) => {
                        let mut m = self.metrics.lock().unwrap();
                        m.cloud_error = Some(reqwest_error_label(&e));
                        m.cloud = false;
                        m.try_cloud = false;
                        seconds = 0;
                    }
                },
                Ok(res) => {
                    let mut m = self.metrics.lock().unwrap();
                    m.cloud_error = Some(format!("HTTPStatus{}", res.status().as_u16()));
                    m.cloud = false;
                    m.try_cloud = false;
                    seconds = 0;
                }
                Err(e) => {
                    let mut m = self.metrics.lock().unwrap();
                    m.cloud_error = Some(reqwest_error_label(&e));
                    m.cloud = false;
                    m.try_cloud = false;
                    seconds = 0;
                }
            }
        }

        // Direct MTProto fallback.
        let mut direct_params = Params::default();
        direct_params.fields.insert(
            "offset".to_string(),
            crate::transport::ParamValue::Text(direct_offset.to_string()),
        );
        direct_params.fields.insert(
            "timeout".to_string(),
            crate::transport::ParamValue::Text(seconds.to_string()),
        );
        let direct_val = self.transport.call("getUpdates", &direct_params).await?;
        let updates = direct_val
            .as_array()
            .cloned()
            .ok_or_else(|| TransportError::Unavailable("invalid direct batch".to_string()))?;

        let result = {
            let mut box_ = self.inbox.lock().unwrap();
            box_.offer(Source::Direct, updates, &self.config.allow_from)
                .map_err(TransportError::Unavailable)?;
            box_.result()
        };
        Ok(Value::Array(result))
    }

    pub async fn status(&self, check: bool) -> Value {
        let client = self.transport.client();
        let online = client.is_some();
        let pending = self.inbox.lock().unwrap().pending_len();

        let (cloud, polls, last_poll_age, cloud_error, direct_error) = {
            let m = self.metrics.lock().unwrap();
            let age = m.last_poll.map(|t| t.elapsed().as_secs());
            (
                m.cloud,
                m.polls,
                age,
                m.cloud_error.clone(),
                m.direct_error.clone(),
            )
        };

        let mode = if cloud {
            "cloud"
        } else if online {
            "mtproto"
        } else {
            "connecting"
        };

        let bot_name = self
            .config
            .identity
            .clone()
            .or_else(|| self.transport.bot_username())
            .unwrap_or_default();

        let mut obj = Map::new();
        obj.insert("bot".to_string(), json!(bot_name));
        obj.insert("connected".to_string(), json!(online || cloud));
        obj.insert("direct_connected".to_string(), json!(online));
        obj.insert("mode".to_string(), json!(mode));
        obj.insert("polls".to_string(), json!(polls));
        obj.insert("last_poll_age".to_string(), json!(last_poll_age));
        obj.insert("pending".to_string(), json!(pending));
        obj.insert("cloud_error".to_string(), json!(cloud_error));
        obj.insert("direct_error".to_string(), json!(direct_error));

        if let (true, Some(client)) = (check && online, client) {
            // Read-only diagnostics matching gateway.py.
            let state_val = match tokio::time::timeout(
                Duration::from_secs(6),
                client.invoke(&tl::functions::updates::GetState {}),
            )
            .await
            {
                Ok(Ok(_)) => json!(true),
                Ok(Err(e)) => json!(invocation_error_label(&e)),
                Err(_) => json!("TimeoutError"),
            };
            obj.insert("state".to_string(), state_val);

            let commands_val = match tokio::time::timeout(
                Duration::from_secs(6),
                client.invoke(&tl::functions::bots::GetBotCommands {
                    scope: tl::enums::BotCommandScope::Default,
                    lang_code: String::new(),
                }),
            )
            .await
            {
                Ok(Ok(cmds)) => json!(cmds.len()),
                Ok(Err(e)) => json!(invocation_error_label(&e)),
                Err(_) => json!("TimeoutError"),
            };
            obj.insert("commands".to_string(), commands_val);

            if let Some(menu_cfg) = &self.config.check_menu {
                let peer_ref = self.transport.resolve_user_peer_ref(menu_cfg.user_id).await;
                let input_user = tl::enums::InputUser::User(tl::types::InputUser {
                    user_id: menu_cfg.user_id,
                    access_hash: peer_ref.auth.hash(),
                });
                let menu_val = match tokio::time::timeout(
                    Duration::from_secs(6),
                    client.invoke(&tl::functions::bots::GetBotMenuButton {
                        user_id: input_user,
                    }),
                )
                .await
                {
                    Ok(Ok(btn)) => match btn {
                        tl::enums::BotMenuButton::Button(w) => {
                            let text_ok = menu_cfg
                                .expected_text
                                .as_deref()
                                .map_or(true, |expected| w.text == expected);
                            let url_ok = menu_cfg
                                .expected_url
                                .as_deref()
                                .map_or(true, |expected| w.url == expected);
                            json!(text_ok && url_ok)
                        }
                        _ => json!(
                            menu_cfg.expected_text.is_none() && menu_cfg.expected_url.is_none()
                        ),
                    },
                    Ok(Err(e)) => json!(invocation_error_label(&e)),
                    Err(_) => json!("TimeoutError"),
                };
                obj.insert("menu".to_string(), menu_val);
            }
        }

        Value::Object(obj)
    }

    pub async fn run_direct_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let err_label = self.run_direct_once(&mut shutdown).await;
            {
                let mut m = self.metrics.lock().unwrap();
                m.direct_ready = false;
                if let Some(label) = err_label {
                    m.direct_error = Some(label);
                }
            }
            self.transport.stop();

            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(25)) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }

    async fn run_direct_once(&self, shutdown: &mut watch::Receiver<bool>) -> Option<String> {
        let session = match FileSession::open(self.config.session_path()) {
            Ok(s) => Arc::new(s),
            Err(_) => return Some("SessionOpenError".to_string()),
        };

        let SenderPool {
            runner,
            updates,
            handle,
        } = SenderPool::new(Arc::clone(&session), self.config.api_id);

        let client = Client::new(handle.clone());
        let mut pool_task = tokio::spawn(runner.run());

        let init_res: Result<(), String> = async {
            let authorized = tokio::time::timeout(Duration::from_secs(20), client.is_authorized())
                .await
                .map_err(|_| "TimeoutError".to_string())?
                .map_err(|e| invocation_error_label(&e))?;

            if !authorized {
                tokio::time::timeout(
                    Duration::from_secs(20),
                    client.bot_sign_in(&self.config.token, &self.config.api_hash),
                )
                .await
                .map_err(|_| "TimeoutError".to_string())?
                .map_err(|e| invocation_error_label(&e))?;
                let _ = session.save();
            }

            let me = tokio::time::timeout(Duration::from_secs(20), client.get_me())
                .await
                .map_err(|_| "TimeoutError".to_string())?
                .map_err(|e| invocation_error_label(&e))?;

            if !me.is_bot() || me.id().bare_id_unchecked() != self.config.bot_id {
                return Err("RuntimeError".to_string());
            }
            if let Some(expected_identity) = &self.config.identity {
                if me.username() != Some(expected_identity.as_str()) {
                    return Err("RuntimeError".to_string());
                }
            }

            self.transport
                .start(client.clone(), Arc::clone(&session), &me)
                .map_err(|e| e.short_name().to_string())?;
            Ok(())
        }
        .await;

        if let Err(err_label) = init_res {
            handle.quit();
            let _ = pool_task.await;
            return Some(err_label);
        }

        let mut update_stream = match client
            .stream_updates(updates, UpdatesConfiguration { catch_up: true })
            .await
        {
            Ok(s) => s,
            Err(_) => {
                handle.quit();
                let _ = pool_task.await;
                return Some("UpdateStreamError".to_string());
            }
        };

        {
            let mut m = self.metrics.lock().unwrap();
            m.direct_error = None;
            m.direct_ready = true;
        }
        self.direct_ready_notify.notify_waiters();

        let exit_err = loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break None;
                    }
                }
                _ = &mut pool_task => {
                    break Some("ConnectionClosed".to_string());
                }
                upd = update_stream.next() => {
                    match upd {
                        Ok(update) => {
                            self.transport.handle_update(update).await;
                        }
                        Err(e) => {
                            break Some(invocation_error_label(&e));
                        }
                    }
                }
            }
        };

        let _ = update_stream.sync_update_state().await;
        let _ = session.save();
        handle.quit();
        let _ = tokio::time::timeout(Duration::from_secs(3), pool_task).await;
        exit_err
    }
}

fn reqwest_error_label(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "TimeoutException".to_string()
    } else if e.is_connect() {
        "ConnectError".to_string()
    } else if e.is_decode() {
        "DecodeError".to_string()
    } else if e.is_status() {
        "HTTPStatusError".to_string()
    } else {
        "HTTPError".to_string()
    }
}

fn invocation_error_label(e: &grammers_mtsender::InvocationError) -> String {
    match e {
        grammers_mtsender::InvocationError::Rpc(rpc) => format!("RpcError({})", rpc.name),
        grammers_mtsender::InvocationError::Io(_) => "OSError".to_string(),
        grammers_mtsender::InvocationError::Deserialize(_) => "DeserializeError".to_string(),
        grammers_mtsender::InvocationError::Dropped(_) => "ConnectionError".to_string(),
        _ => "InvocationError".to_string(),
    }
}
