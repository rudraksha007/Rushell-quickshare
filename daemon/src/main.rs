use std::collections::HashMap;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rqs_lib::channel::{ChannelMessage, Message, TransferAction, TransferKind};
use rqs_lib::hdl::info::TransferPayload;
use rqs_lib::{EndpointInfo, OutboundPayload, RQS, SendInfo, TransferState, Visibility};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc};
use tracing_subscriber::EnvFilter;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct DaemonConfig {
    visible: bool,
    device_name: Option<String>,
    download_dir: Option<String>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            visible: true,
            device_name: None,
            download_dir: None,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct DeviceRecord {
    id: String,
    name: String,
    device_type: String,
    ip: Option<String>,
    port: Option<String>,
    ble_addr: Option<String>,
    is_ble: bool,
    last_seen: u64,
}

#[derive(Clone, Debug, Serialize)]
struct TransferRecord {
    id: String,
    kind: String,
    peer_name: String,
    files: Vec<String>,
    total_bytes: u64,
    state: String,
    pin_code: Option<String>,
    destination: Option<String>,
    preview: Option<String>,
    updated_at: u64,
}

struct SharedState {
    visible: bool,
    discovering: bool,
    device_name: String,
    download_dir: PathBuf,
    devices: HashMap<String, (EndpointInfo, DeviceRecord)>,
    transfers: HashMap<String, TransferRecord>,
}

impl SharedState {
    fn snapshot_json(&self) -> serde_json::Value {
        let mut devs: Vec<DeviceRecord> = self.devices.values().map(|(_, r)| r.clone()).collect();
        devs.sort_by(|a, b| b.last_seen.cmp(&a.last_seen));
        let mut xfers: Vec<TransferRecord> = self.transfers.values().cloned().collect();
        xfers.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        serde_json::json!({
            "visible": self.visible,
            "discovering": self.discovering,
            "device_name": self.device_name,
            "download_dir": self.download_dir.to_string_lossy(),
            "devices": devs,
            "transfers": xfers,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum IpcReq {
    GetState,
    Subscribe,
    SetVisible { visible: bool },
    StartDiscovery,
    StopDiscovery,
    SendFiles { device_id: String, files: Vec<String> },
    AcceptTransfer { id: String },
    DeclineTransfer { id: String },
    CancelTransfer { id: String },
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn runtime_dir() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

fn config_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/tmp".into())).join(".config"))
        .join("rushell/quickshare/config.json")
}

fn load_config() -> DaemonConfig {
    let p = config_path();
    std::fs::read(&p)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save_config(cfg: &DaemonConfig) {
    let p = config_path();
    if let Some(parent) = p.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(data) = serde_json::to_vec_pretty(cfg) {
        let tmp = p.with_extension("tmp");
        if std::fs::write(&tmp, data).is_ok() {
            let _ = std::fs::rename(&tmp, &p);
        }
    }
}

fn acquire_lock(lock_path: &Path) -> anyhow::Result<std::fs::File> {
    let f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(lock_path)?;
    let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        anyhow::bail!("rushell-quickshare is already running");
    }
    Ok(f)
}

fn state_str(s: &TransferState) -> String {
    format!("{s:?}")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(if std::env::var("RUST_LOG").is_ok() {
            EnvFilter::builder().from_env_lossy()
        } else {
            EnvFilter::builder().parse_lossy("info,rqs_lib=info,mdns_sd=error,polling=error,neli=error,bluez_async=error,btleplug=error")
        })
        .init();

    let rt_dir = runtime_dir();
    let _lock = acquire_lock(&rt_dir.join("rushell-quickshare.lock"))?;
    let sock_path = rt_dir.join("rushell-quickshare.sock");
    let _ = std::fs::remove_file(&sock_path);

    let mut cfg = load_config();
    let download_dir = cfg
        .download_dir
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::download_dir()
                .unwrap_or_else(|| PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/tmp".into())).join("Downloads"))
                .join("QuickShare")
        });
    let _ = std::fs::create_dir_all(&download_dir);

    let device_name = cfg.device_name.clone().unwrap_or_else(|| {
        std::fs::read_to_string("/etc/hostname")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Rushell Linux".to_string())
    });

    let vis = if cfg.visible { Visibility::Visible } else { Visibility::Invisible };
    let mut rqs = RQS::new(vis, None, Some(download_dir.clone()), Some(device_name.clone()));
    let (send_tx, _ble_rx) = rqs.run().await?;

    let state = Arc::new(Mutex::new(SharedState {
        visible: cfg.visible,
        discovering: false,
        device_name: device_name.clone(),
        download_dir: download_dir.clone(),
        devices: HashMap::new(),
        transfers: HashMap::new(),
    }));

    let (evt_tx, _) = broadcast::channel::<String>(128);

    // Track RQS transfer events.
    {
        let mut rx = rqs.message_sender.subscribe();
        let state = state.clone();
        let evt_tx = evt_tx.clone();
        let dl_dir = download_dir.clone();
        tokio::spawn(async move {
            while let Ok(cm) = rx.recv().await {
                let Message::Client(mc) = &cm.msg else { continue };
                let mut rec_opt = None;
                {
                    let mut st = state.lock().unwrap();
                    let entry = st.transfers.entry(cm.id.clone()).or_insert_with(|| TransferRecord {
                        id: cm.id.clone(),
                        kind: match mc.kind {
                            TransferKind::Inbound => "inbound".into(),
                            TransferKind::Outbound => "outbound".into(),
                        },
                        peer_name: "Nearby Device".into(),
                        files: vec![],
                        total_bytes: 0,
                        state: "Initial".into(),
                        pin_code: None,
                        destination: None,
                        preview: None,
                        updated_at: now_secs(),
                    });
                    entry.kind = match mc.kind {
                        TransferKind::Inbound => "inbound".into(),
                        TransferKind::Outbound => "outbound".into(),
                    };
                    if let Some(s) = &mc.state {
                        entry.state = state_str(s);
                    }
                    if let Some(md) = &mc.metadata {
                        if let Some(src) = &md.source {
                            if !src.name.is_empty() {
                                entry.peer_name = src.name.clone();
                            }
                        }
                        if md.pin_code.is_some() {
                            entry.pin_code = md.pin_code.clone();
                        }
                        if md.destination.is_some() {
                            entry.destination = md.destination.clone();
                        }
                        if md.payload_preview.is_some() {
                            entry.preview = md.payload_preview.clone();
                        }
                        if let Some(payload) = &md.payload {
                            match payload {
                                TransferPayload::Files(fs) => {
                                    entry.files = fs.clone();
                                }
                                TransferPayload::Text(t) | TransferPayload::Url(t) => {
                                    entry.preview = Some(t.clone());
                                    if mc.state == Some(TransferState::Finished) && mc.kind == TransferKind::Inbound {
                                        let path = dl_dir.join(format!("received-text-{}.txt", now_secs()));
                                        let _ = std::fs::write(&path, t);
                                        entry.destination = Some(path.to_string_lossy().into_owned());
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    entry.updated_at = now_secs();
                    rec_opt = Some(entry.clone());
                }
                if let Some(rec) = rec_opt {
                    let msg = serde_json::json!({ "event": "transfer", "transfer": rec }).to_string();
                    let _ = evt_tx.send(msg);
                }
            }
        });
    }

    let listener = UnixListener::bind(&sock_path)?;
    let rqs = Arc::new(tokio::sync::Mutex::new(rqs));
    let mut discovery_task: Option<tokio::task::JoinHandle<()>> = None;

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;

    loop {
        tokio::select! {
            _ = sigterm.recv() => break,
            _ = sigint.recv() => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { continue };
                let state = state.clone();
                let evt_tx = evt_tx.clone();
                let rqs = rqs.clone();
                let send_tx = send_tx.clone();
                // Handle each client on a task; discovery start/stop uses rqs mutex.
                let mut cfg_copy = cfg.clone();
                tokio::spawn(async move {
                    let _ = handle_client(stream, state, evt_tx, rqs, send_tx, &mut cfg_copy).await;
                });
            }
        }
    }

    if let Some(h) = discovery_task.take() {
        h.abort();
    }
    let _ = std::fs::remove_file(&sock_path);
    let mut guard = rqs.lock().await;
    guard.stop_discovery();
    let _ = tokio::time::timeout(Duration::from_secs(5), guard.stop()).await;
    Ok(())
}

async fn handle_client(
    stream: UnixStream,
    state: Arc<Mutex<SharedState>>,
    evt_tx: broadcast::Sender<String>,
    rqs: Arc<tokio::sync::Mutex<RQS>>,
    send_tx: mpsc::Sender<SendInfo>,
    cfg: &mut DaemonConfig,
) -> anyhow::Result<()> {
    let (rd, mut wr) = stream.into_split();
    let mut lines = BufReader::new(rd).lines();

    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: IpcReq = match serde_json::from_str(trimmed) {
            Ok(r) => r,
            Err(e) => {
                let err = serde_json::json!({ "ok": false, "error": format!("Invalid request: {e}") }).to_string();
                wr.write_all(format!("{err}\n").as_bytes()).await?;
                continue;
            }
        };

        match req {
            IpcReq::GetState => {
                let mut resp = state.lock().unwrap().snapshot_json();
                resp["ok"] = serde_json::Value::Bool(true);
                wr.write_all(format!("{resp}\n").as_bytes()).await?;
            }
            IpcReq::Subscribe => {
                let mut snap = state.lock().unwrap().snapshot_json();
                snap["event"] = serde_json::Value::String("snapshot".into());
                wr.write_all(format!("{snap}\n").as_bytes()).await?;
                let mut rx = evt_tx.subscribe();
                while let Ok(ev) = rx.recv().await {
                    if wr.write_all(format!("{ev}\n").as_bytes()).await.is_err() {
                        break;
                    }
                }
                break;
            }
            IpcReq::SetVisible { visible } => {
                {
                    let guard = rqs.lock().await;
                    let vis_sender = guard.visibility_sender.lock().unwrap();
                    let _ = vis_sender.send(if visible { Visibility::Visible } else { Visibility::Invisible });
                }
                cfg.visible = visible;
                save_config(cfg);
                let snap = {
                    let mut st = state.lock().unwrap();
                    st.visible = visible;
                    st.snapshot_json()
                };
                let ev = serde_json::json!({ "event": "state", "visible": visible, "discovering": snap["discovering"] }).to_string();
                let _ = evt_tx.send(ev);
                let resp = serde_json::json!({ "ok": true, "visible": visible }).to_string();
                wr.write_all(format!("{resp}\n").as_bytes()).await?;
            }
            IpcReq::StartDiscovery => {
                let already = state.lock().unwrap().discovering;
                if !already {
                    let (etx, mut erx) = broadcast::channel::<EndpointInfo>(32);
                    let res = {
                        let mut guard = rqs.lock().await;
                        guard.discovery(etx)
                    };
                    if let Err(e) = res {
                        let resp = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                        wr.write_all(format!("{resp}\n").as_bytes()).await?;
                        continue;
                    }
                    state.lock().unwrap().discovering = true;
                    let st_clone = state.clone();
                    let evt_clone = evt_tx.clone();
                    tokio::spawn(async move {
                        while let Ok(ei) = erx.recv().await {
                            let devs = {
                                let mut st = st_clone.lock().unwrap();
                                if !st.discovering {
                                    break;
                                }
                                let changed = if ei.present == Some(false) {
                                    st.devices.remove(&ei.id).is_some()
                                } else {
                                    let is_ble = ei.ble_addr.is_some();
                                    if !is_ble && (ei.ip.is_none() || ei.port.is_none()) {
                                        false
                                    } else {
                                        let rec = DeviceRecord {
                                            id: ei.id.clone(),
                                            name: ei.name.clone().unwrap_or_else(|| "Nearby Device".into()),
                                            device_type: ei.rtype.as_ref().map(|t| format!("{t:?}")).unwrap_or_else(|| "Unknown".into()),
                                            ip: ei.ip.clone(),
                                            port: ei.port.clone(),
                                            ble_addr: ei.ble_addr.clone(),
                                            is_ble,
                                            last_seen: now_secs(),
                                        };
                                        st.devices.insert(ei.id.clone(), (ei, rec));
                                        true
                                    }
                                };
                                if changed {
                                    let mut list: Vec<DeviceRecord> = st.devices.values().map(|(_, r)| r.clone()).collect();
                                    list.sort_by(|a, b| b.last_seen.cmp(&a.last_seen));
                                    Some(list)
                                } else {
                                    None
                                }
                            };
                            if let Some(list) = devs {
                                let msg = serde_json::json!({ "event": "devices", "devices": list }).to_string();
                                let _ = evt_clone.send(msg);
                            }
                        }
                    });
                    let _ = evt_tx.send(serde_json::json!({ "event": "state", "visible": state.lock().unwrap().visible, "discovering": true }).to_string());
                }
                wr.write_all(b"{\"ok\":true}\n").await?;
            }
            IpcReq::StopDiscovery => {
                {
                    let mut guard = rqs.lock().await;
                    guard.stop_discovery();
                }
                {
                    let mut st = state.lock().unwrap();
                    st.discovering = false;
                    st.devices.clear();
                }
                let _ = evt_tx.send(serde_json::json!({ "event": "state", "visible": state.lock().unwrap().visible, "discovering": false }).to_string());
                wr.write_all(b"{\"ok\":true}\n").await?;
            }
            IpcReq::SendFiles { device_id, files } => {
                if files.is_empty() {
                    wr.write_all(b"{\"ok\":false,\"error\":\"No files selected\"}\n").await?;
                    continue;
                }
                let ep = {
                    let st = state.lock().unwrap();
                    st.devices.get(&device_id).map(|(e, _)| e.clone())
                };
                let Some(ei) = ep else {
                    wr.write_all(b"{\"ok\":false,\"error\":\"Selected device is no longer available\"}\n").await?;
                    continue;
                };
                let is_ble = ei.ble_addr.is_some();
                let si = SendInfo {
                    id: ei.id.clone(),
                    name: ei.name.clone().unwrap_or_else(|| "Nearby Device".into()),
                    addr: if is_ble {
                        String::new()
                    } else {
                        format!("{}:{}", ei.ip.clone().unwrap_or_default(), ei.port.clone().unwrap_or_default())
                    },
                    ob: OutboundPayload::Files(files.clone()),
                    ble: is_ble,
                };
                let total_bytes: u64 = files.iter().filter_map(|p| std::fs::metadata(p).ok()).map(|m| m.len()).sum();
                let file_names: Vec<String> = files
                    .iter()
                    .map(|p| Path::new(p).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| p.clone()))
                    .collect();
                {
                    let mut st = state.lock().unwrap();
                    let rec = TransferRecord {
                        id: ei.id.clone(),
                        kind: "outbound".into(),
                        peer_name: si.name.clone(),
                        files: file_names,
                        total_bytes,
                        state: "Initial".into(),
                        pin_code: None,
                        destination: None,
                        preview: None,
                        updated_at: now_secs(),
                    };
                    st.transfers.insert(ei.id.clone(), rec.clone());
                    let _ = evt_tx.send(serde_json::json!({ "event": "transfer", "transfer": rec }).to_string());
                }
                if let Err(e) = send_tx.send(si).await {
                    let resp = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                    wr.write_all(format!("{resp}\n").as_bytes()).await?;
                    continue;
                }
                let resp = serde_json::json!({ "ok": true, "transfer_id": ei.id }).to_string();
                wr.write_all(format!("{resp}\n").as_bytes()).await?;
            }
            IpcReq::AcceptTransfer { id } => {
                let guard = rqs.lock().await;
                let _ = guard.message_sender.send(ChannelMessage {
                    id,
                    msg: Message::Lib { action: TransferAction::ConsentAccept },
                });
                wr.write_all(b"{\"ok\":true}\n").await?;
            }
            IpcReq::DeclineTransfer { id } => {
                let guard = rqs.lock().await;
                let _ = guard.message_sender.send(ChannelMessage {
                    id,
                    msg: Message::Lib { action: TransferAction::ConsentDecline },
                });
                wr.write_all(b"{\"ok\":true}\n").await?;
            }
            IpcReq::CancelTransfer { id } => {
                let guard = rqs.lock().await;
                let _ = guard.message_sender.send(ChannelMessage {
                    id,
                    msg: Message::Lib { action: TransferAction::TransferCancel },
                });
                wr.write_all(b"{\"ok\":true}\n").await?;
            }
        }
    }
    Ok(())
}
