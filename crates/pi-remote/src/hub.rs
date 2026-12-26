//! The background process that answers this Mac's paired phones.
//!
//! One task owns all state, so an answer, a repeated request and the action
//! they cause are handled one after the other.
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};

use crate::account::Account;
use crate::approval::{self, Decision};
use crate::cipher::{Channel, Handshake};
use crate::gate::Gate;
use crate::relay::{Ended, Heard, Said};
use crate::session::{self, Driver, Live, NEVER_STARTED, spawn};
use crate::store::{self, Host};
use crate::transcript::{Applied, Transcript};

const FLUSH: Duration = Duration::from_millis(100);
/// How the child's own permission gate (`--acp-permissions`) titles a question.
const DIALOG_TITLE: &str = "pi-rs:acp-permission";
const PAIRING_LIFETIME: Duration = Duration::from_secs(5 * 60);
/// A finished child keeps the session file; let go of it soon.
const IDLE_CHILD: Duration = Duration::from_secs(10);
const UNUSED_SESSION: Duration = Duration::from_secs(30 * 60);
const REMEMBERED: usize = 512;
const TEXT_LIMIT: usize = 256 * 1024;
/// Terminals that already run find this process within this time.
const TERMINALS_ARRIVE: Duration = Duration::from_secs(6);
const MOST_SHAKING: usize = 8;
const SHAKING_LIFETIME: Duration = Duration::from_secs(10);

type Local = mpsc::UnboundedSender<Value>;
type Answer = std::result::Result<Value, (&'static str, String)>;

enum Input {
    LocalOpened(u64, Local),
    LocalSaid(u64, Value),
    LocalClosed(u64),
    Relay(Heard),
    RelayDown(Option<Ended>, Option<String>),
    /// What the server lists for this Mac, or that it no longer does.
    Listed(Option<Vec<String>>),
    Child(String, Option<Value>),
    /// The result of work done beside the loop, for one phone's request.
    Finished {
        phone: String,
        id: Value,
        answer: Answer,
    },
    PairingReady(u64, std::result::Result<Host, String>),
    Paired(u64, u32, std::result::Result<store::Client, String>),
}

enum Phone {
    Shaking {
        handshake: Box<Handshake>,
        key: Option<String>,
        since: Instant,
    },
    /// Waits for the owner's answer on the Mac.
    Confirming {
        channel: Channel,
        key: String,
        label: String,
        code: String,
    },
    Ready {
        channel: Channel,
        key: String,
        open: Option<Open>,
    },
}

/// The session a phone looks at, and the last event it was sent.
struct Open {
    session: String,
    seq: u64,
}

/// Something a session was asked for a phone.
struct Request {
    session: String,
    phone: String,
    id: Value,
    /// A message that joins the running turn, if there is one.
    steer: Option<String>,
}

/// A phone's request that waits until the session has one clear owner.
struct Later {
    phone: String,
    id: Value,
    method: String,
    params: Value,
}

struct Pairing {
    local: u64,
    secret: [u8; 32],
    since: Instant,
    peer: Option<u32>,
}

/// Answers to requests that changed something, so a repeat changes nothing.
#[derive(Default)]
struct Replies {
    order: VecDeque<String>,
    answers: HashMap<String, Option<Value>>,
}

#[derive(Clone)]
struct Known {
    modified: SystemTime,
    id: String,
    title: Option<String>,
    folder: PathBuf,
}
type Catalog = Arc<Mutex<HashMap<PathBuf, Option<Known>>>>;

struct Hub {
    directory: PathBuf,
    account: Account,
    host: Option<Host>,
    /// Asks the relay task to connect for this host, or not at all.
    wanted: watch::Sender<Option<Host>>,
    relay: mpsc::UnboundedSender<Said>,
    inputs: mpsc::UnboundedSender<Input>,
    locals: HashMap<u64, Local>,
    phones: HashMap<u32, Phone>,
    replies: HashMap<String, Replies>,
    sessions: HashMap<String, Live>,
    /// Questions that hooks announced, by title: session and request.
    announced: HashMap<String, (String, String)>,
    /// The pi-rs of the last terminal; it also runs sessions for the phone.
    pi: PathBuf,
    /// First messages of new sessions: phone, request, text.
    starting: HashMap<String, (String, Value, String)>,
    later: HashMap<String, Vec<Later>>,
    /// Terminals may still be on their way to this process.
    waits_for_terminals: Instant,
    /// Requests that wait for a child or a terminal, by the id it was given.
    asked: HashMap<String, Request>,
    pairing: Option<Pairing>,
    pairing_ended: Option<Instant>,
    catalog: Catalog,
    instance: String,
    connected: bool,
    problem: Option<String>,
    awake: Option<std::process::Child>,
}

pub(crate) fn socket(directory: &Path) -> PathBuf {
    directory.join("hub.sock")
}

/// Serve until no phone is paired. Returns at once when another hub runs.
pub(crate) async fn serve(directory: PathBuf) -> Result<()> {
    store::prepare(&directory)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join("hub.lock"))?;
    if lock.try_lock().is_err() {
        return Ok(());
    }
    let path = socket(&directory);
    let _ = std::fs::remove_file(&path);
    // The directory is readable by its owner only, and so is the socket.
    let listener = UnixListener::bind(&path)?;
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    }
    let (inputs, mut received) = mpsc::unbounded_channel();
    let accepting = inputs.clone();
    tokio::spawn(async move {
        let mut next = 0;
        while let Ok((stream, _)) = listener.accept().await {
            next += 1;
            tokio::spawn(local(next, stream, accepting.clone()));
        }
    });
    let account = Account::new()?;
    let host = store::load(&directory)?;
    let (wanted, wants) = watch::channel(None);
    let (relay, said) = mpsc::unbounded_channel();
    tokio::spawn(stay_connected(account.clone(), wants, said, inputs.clone()));
    let mut hub = Hub {
        directory,
        account,
        host,
        wanted,
        relay,
        inputs,
        locals: HashMap::new(),
        phones: HashMap::new(),
        replies: HashMap::new(),
        sessions: HashMap::new(),
        announced: HashMap::new(),
        pi: beside(std::env::current_exe().ok().as_deref()),
        starting: HashMap::new(),
        later: HashMap::new(),
        waits_for_terminals: Instant::now(),
        asked: HashMap::new(),
        pairing: None,
        pairing_ended: None,
        catalog: Catalog::default(),
        instance: uuid::Uuid::new_v4().to_string(),
        connected: false,
        problem: None,
        awake: None,
    };
    hub.update_wanted();
    let mut flush = tokio::time::interval(FLUSH);
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    let mut unused_since = Instant::now();
    loop {
        let streaming = hub
            .sessions
            .values()
            .any(|live| live.transcript.has_unsent());
        tokio::select! {
            Some(input) = received.recv() => {
                hub.handle(input);
                hub.publish();
            }
            _ = flush.tick(), if streaming => {
                for live in hub.sessions.values_mut() {
                    live.transcript.flush();
                }
                hub.publish();
            }
            _ = sweep.tick() => {
                hub.sweep();
                hub.publish();
                let used = hub.pairing.is_some()
                    || hub.host.as_ref().is_some_and(|host| !host.clients.is_empty());
                if used {
                    unused_since = Instant::now();
                } else if unused_since.elapsed() > Duration::from_secs(30) {
                    break;
                }
            }
        }
    }
    let _ = std::fs::remove_file(path);
    drop(lock);
    Ok(())
}

async fn local(id: u64, stream: UnixStream, inputs: mpsc::UnboundedSender<Input>) {
    let (read, mut write) = stream.into_split();
    let (sender, mut lines) = mpsc::unbounded_channel::<Value>();
    if inputs.send(Input::LocalOpened(id, sender)).is_err() {
        return;
    }
    let writer = tokio::spawn(async move {
        while let Some(line) = lines.recv().await {
            if write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let mut lines = BufReader::new(read).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Ok(value) = serde_json::from_str(&line)
            && inputs.send(Input::LocalSaid(id, value)).is_err()
        {
            break;
        }
    }
    let _ = inputs.send(Input::LocalClosed(id));
    // The hub drops its sender, which ends the writer.
    let _ = writer.await;
}

async fn stay_connected(
    account: Account,
    mut wants: watch::Receiver<Option<Host>>,
    mut said: mpsc::UnboundedReceiver<Said>,
    inputs: mpsc::UnboundedSender<Input>,
) {
    let mut wait = Duration::from_secs(1);
    loop {
        let host = wants.borrow_and_update().clone();
        let Some((host, id)) = host.and_then(|host| host.id.clone().map(|id| (host, id))) else {
            if wants.changed().await.is_err() {
                return;
            }
            continue;
        };
        let attempt = async {
            let listed = account.hosts(&host.tenant).await?;
            if !listed.enabled {
                return Err(Error::Config(
                    "remote is not enabled for this tenant yet".into(),
                ));
            }
            let own = listed.hosts.into_iter().find(|listed| listed.id == id);
            let matches = own
                .as_ref()
                .is_some_and(|own| own.public_key == host.public_key);
            let keys = own.map(|own| {
                own.clients
                    .into_iter()
                    .map(|client| client.public_key)
                    .collect()
            });
            let _ = inputs.send(Input::Listed(keys.filter(|_| matches)));
            if !matches {
                return Err(Error::Config("this Mac is no longer registered".into()));
            }
            let ticket = account.ticket(&host.tenant, &id, &host.public_key).await?;
            // Frames for phones of an earlier connection mean nothing now.
            while said.try_recv().is_ok() {}
            let heard = inputs.clone();
            crate::relay::run(&account.relay, &ticket, &mut said, move |message| {
                let _ = heard.send(Input::Relay(message));
            })
            .await
        };
        let started = Instant::now();
        let result = tokio::select! {
            result = attempt => result,
            // The Mac left its account, or registered again.
            () = no_longer(&mut wants, &id) => Ok(Ended::Lost),
        };
        let (ended, problem) = match result {
            Ok(ended) => (Some(ended), None),
            Err(error) => (None, Some(error.to_string())),
        };
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        let _ = inputs.send(Input::RelayDown(ended, problem));
        if ended == Some(Ended::Renew) {
            continue;
        }
        let pause = if ended == Some(Ended::Replaced) {
            Duration::from_secs(30)
        } else {
            wait
        };
        wait = (wait * 2).min(Duration::from_secs(120));
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            changed = wants.changed() => if changed.is_err() { return; },
        }
    }
}

async fn no_longer(wants: &mut watch::Receiver<Option<Host>>, id: &str) {
    loop {
        if wants.changed().await.is_err()
            || wants
                .borrow_and_update()
                .as_ref()
                .and_then(|host| host.id.as_deref())
                != Some(id)
        {
            return;
        }
    }
}

impl Hub {
    fn handle(&mut self, input: Input) {
        match input {
            Input::LocalOpened(id, sender) => {
                self.locals.insert(id, sender);
            }
            Input::LocalSaid(id, value) => self.local(id, &value),
            Input::LocalClosed(id) => self.local_closed(id),
            Input::Relay(Heard::Text(value)) => self.relay_text(&value),
            Input::Relay(Heard::Frame { peer, frame }) => self.frame(peer, &frame),
            Input::RelayDown(ended, problem) => {
                self.connected = false;
                self.phones.clear();
                self.problem = problem.or_else(|| {
                    (ended == Some(Ended::Replaced))
                        .then(|| "another pi-rs uses this Mac's registration".into())
                });
                if let Some(pairing) = &mut self.pairing {
                    pairing.peer = None;
                }
                self.count_phones();
            }
            Input::Listed(keys) => self.listed(keys),
            Input::Child(id, value) => self.child(&id, value),
            Input::Finished { phone, id, answer } => self.answer(&phone, &id, answer),
            Input::PairingReady(local, result) => self.pairing_ready(local, result),
            Input::Paired(local, peer, result) => self.paired(local, peer, result),
        }
    }

    fn tell(&self, local: u64, value: Value) {
        if let Some(sender) = self.locals.get(&local) {
            let _ = sender.send(value);
        }
    }

    fn save(&mut self) {
        if let Some(host) = &self.host
            && let Err(error) = store::save(&self.directory, host)
        {
            self.problem = Some(error.to_string());
        }
    }

    /// Connect only while a phone is paired or being paired.
    fn update_wanted(&self) {
        let host = self
            .host
            .clone()
            .filter(|host| self.pairing.is_some() || !host.clients.is_empty());
        self.wanted.send_if_modified(|held| {
            let id = |host: &Option<Host>| host.as_ref().and_then(|host| host.id.clone());
            let changed = id(held) != id(&host);
            *held = host;
            changed
        });
    }

    /// The server may remove phones, never add them.
    fn listed(&mut self, keys: Option<Vec<String>>) {
        let Some(host) = &mut self.host else { return };
        let before = host.clients.len();
        match keys {
            Some(keys) => host
                .clients
                .retain(|client| keys.contains(&client.public_key)),
            None => {
                host.clients.clear();
                host.id = None;
            }
        }
        if host.clients.len() != before || host.id.is_none() {
            self.save();
            self.drop_unknown_phones();
            self.update_wanted();
        }
    }

    fn drop_unknown_phones(&mut self) {
        let host = &self.host;
        let gone: Vec<u32> = self
            .phones
            .iter()
            .filter(|(_, phone)| match phone {
                Phone::Ready { key, .. } | Phone::Shaking { key: Some(key), .. } => {
                    host.as_ref().is_none_or(|host| host.client(key).is_none())
                }
                _ => false,
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in gone {
            self.drop_phone(peer);
        }
    }

    fn drop_phone(&mut self, peer: u32) {
        self.phones.remove(&peer);
        let _ = self.relay.send(Said::Drop { peer });
        self.count_phones();
    }

    /// Tell the terminals, so the person at the Mac sees that a phone watches.
    fn count_phones(&self) {
        let count = self
            .phones
            .values()
            .filter(|phone| matches!(phone, Phone::Ready { .. }))
            .count();
        for live in self.sessions.values() {
            if let Driver::Terminal(local) = live.driver {
                self.tell(local, json!({"type":"phones","count":count}));
            }
        }
    }

    // --- Local connections: terminals, hooks and `pi-remote` ---

    fn local(&mut self, id: u64, value: &Value) {
        match value["type"].as_str() {
            Some("ask") => self.announce(id, value),
            Some("open") => self.terminal_open(id, value),
            Some("event") => {
                if let Some(session) = self.held_by(id) {
                    self.worker_event(&session, &value["value"]);
                }
            }
            Some("model") => {
                if let Some(live) = self.held_by(id).and_then(|id| self.sessions.get_mut(&id))
                    && let (Some(provider), Some(model)) =
                        (value["provider"].as_str(), value["id"].as_str())
                {
                    live.transcript.select_model(provider, model);
                }
            }
            Some("answered") => {
                if let Some(live) = self.held_by(id).and_then(|id| self.sessions.get_mut(&id)) {
                    let decision = if value["allowed"] == true {
                        "allowed"
                    } else {
                        "denied"
                    };
                    live.close_dialog(&value["dialog"], decision, "terminal");
                }
            }
            Some("reply") => {
                if let Some(Request {
                    session,
                    phone,
                    id: request,
                    steer,
                }) = value["id"].as_str().and_then(|id| self.asked.remove(id))
                {
                    // Refused, or it started a turn of its own.
                    if value["result"]["queued"] != true
                        && let Some(text) = steer
                        && let Some(live) = self.sessions.get(&session)
                    {
                        let _ = Gate::new(&self.directory, &live.path).not_a_steer(&text);
                    }
                    let answer = match value["error"].as_str() {
                        Some(error) => Err(("failed", error.to_owned())),
                        None if value["models"].is_array() => {
                            let current = value["current"]["provider"]
                                .as_str()
                                .zip(value["current"]["id"].as_str());
                            let current =
                                current.map(|(provider, id)| (provider.to_owned(), id.to_owned()));
                            Ok(model_list(value, current))
                        }
                        None => {
                            let mut result = value["result"].clone();
                            if result["queued"].is_boolean() {
                                result["session"] = json!(session);
                            }
                            Ok(result)
                        }
                    };
                    self.answer(&phone, &request, answer);
                }
            }
            Some("pair") => self.start_pairing(id, value),
            Some("confirm") => self.confirm(id, value["code"].as_str(), value["accept"] == true),
            Some("status") => {
                let phones: Vec<_> = self
                    .phones
                    .values()
                    .filter_map(|phone| match phone {
                        Phone::Ready { key, .. } => Some(key.clone()),
                        _ => None,
                    })
                    .collect();
                self.tell(
                    id,
                    json!({
                        "type":"status","version":env!("CARGO_PKG_VERSION"),
                        "connected":self.connected,"problem":self.problem,"phones":phones
                    }),
                );
            }
            Some("reload") => {
                match store::load(&self.directory) {
                    Ok(host) => self.host = host,
                    Err(error) => self.problem = Some(error.to_string()),
                }
                self.drop_unknown_phones();
                self.update_wanted();
                self.tell(id, json!({"type":"reloaded"}));
            }
            // An updated pi-rs replaces an idle older hub.
            Some("replace") => {
                let idle =
                    self.pairing.is_none() && self.sessions.values().all(|live| !live.busy());
                self.tell(id, json!({"type":"replacing","ok":idle}));
                if idle {
                    let _ = std::fs::remove_file(socket(&self.directory));
                    std::process::exit(0);
                }
            }
            _ => {}
        }
    }

    fn held_by(&self, local: u64) -> Option<String> {
        self.sessions
            .values()
            .find(|live| matches!(live.driver, Driver::Terminal(held) if held == local))
            .map(|live| live.id.clone())
    }

    /// A hook is about to ask in the terminal. It learns whether the phone
    /// already allowed this kind of call.
    fn announce(&mut self, local: u64, value: &Value) {
        let path = PathBuf::from(value["path"].as_str().unwrap_or_default());
        let path = path.canonicalize().unwrap_or(path);
        let request = value["request"].to_string();
        let live = self.sessions.values().find(|live| {
            matches!(live.driver, Driver::Terminal(_))
                && (live.path == path || live.path.canonicalize().is_ok_and(|real| real == path))
        });
        let allowed = live.is_some_and(|live| live.covers(&request));
        if let (false, Some(live), Some(title)) = (allowed, live, value["title"].as_str()) {
            if self.announced.len() >= REMEMBERED {
                self.announced.clear();
            }
            self.announced
                .insert(title.into(), (live.id.clone(), request));
        }
        self.tell(local, json!({"type":"announced","allowed":allowed}));
    }

    fn terminal_open(&mut self, local: u64, value: &Value) {
        self.terminal_left(local);
        let path = PathBuf::from(value["path"].as_str().unwrap_or_default());
        let loaded = tokio::task::block_in_place(|| Live::load(&path));
        let Ok(mut live) = loaded else {
            self.tell(local, json!({"type":"unavailable"}));
            return;
        };
        if let Some(pi) = value["pi"].as_str() {
            self.pi = pi.into();
        }
        if let Some(held) = self.sessions.get_mut(&live.id) {
            if matches!(held.driver, Driver::Child(_) | Driver::Closing) {
                if !held.busy() {
                    // Dropping its input ends the child.
                    held.driver = Driver::Closing;
                }
                self.tell(local, json!({"type":"unavailable"}));
                return;
            }
            // The terminal's file is the truth; phones read it again.
            live.allows_changes = held.allows_changes;
        }
        live.driver = Driver::Terminal(local);
        live.running = value["running"] == true;
        if let (Some(provider), Some(model)) = (value["provider"].as_str(), value["model"].as_str())
        {
            live.transcript.select_model(provider, model);
        }
        let id = live.id.clone();
        self.sessions.insert(id.clone(), live);
        self.reopen(&id);
        self.count_phones();
        self.sessions_changed();
    }

    fn terminal_left(&mut self, local: u64) {
        let Some(id) = self.held_by(local) else {
            return;
        };
        if let Some(live) = self.sessions.get_mut(&id) {
            live.settle();
            live.driver = Driver::None;
            live.used = Instant::now();
        }
        self.fail_requests(&id, "pi-rs stopped before it answered");
        self.sessions_changed();
    }

    fn local_closed(&mut self, id: u64) {
        self.terminal_left(id);
        self.locals.remove(&id);
        if self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.local == id)
        {
            self.end_pairing(false);
        }
    }

    // --- Pairing ---

    fn start_pairing(&mut self, local: u64, value: &Value) {
        if self.pairing.is_some() {
            self.tell(
                local,
                json!({"type":"failed","message":"pairing is already in progress"}),
            );
            return;
        }
        let account = self.account.clone();
        let known = self.host.clone();
        let label = value["label"].as_str().unwrap_or("Mac").to_owned();
        let tenant = value["tenant"].as_str().map(str::to_owned);
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            let ready = async {
                let tenant = match tenant.or_else(|| known.as_ref().map(|host| host.tenant.clone()))
                {
                    Some(tenant) => tenant,
                    None => account.tenant().await?,
                };
                let mut host = match known {
                    Some(host) if host.tenant == tenant => host,
                    Some(host) if !host.clients.is_empty() => {
                        return Err(Error::Config(
                            "this Mac is paired in another tenant; remove its phones first".into(),
                        ));
                    }
                    _ => Host::new(label, tenant.clone())?,
                };
                let listed = account.hosts(&tenant).await?;
                if !listed.enabled {
                    return Err(Error::Config(
                        "remote is not enabled for this tenant yet".into(),
                    ));
                }
                let registered = host.id.as_ref().is_some_and(|id| {
                    listed
                        .hosts
                        .iter()
                        .any(|own| &own.id == id && own.public_key == host.public_key)
                });
                if !registered {
                    let own = account
                        .register(&tenant, &host.label, &host.public_key)
                        .await?;
                    host.id = Some(own.id);
                    host.clients.clear();
                }
                Ok(host)
            };
            let result = ready.await.map_err(|error: Error| error.to_string());
            let _ = inputs.send(Input::PairingReady(local, result));
        });
    }

    fn pairing_ready(&mut self, local: u64, result: std::result::Result<Host, String>) {
        let host = match result {
            Ok(host) if !host.id.as_deref().is_some_and(|id| valid_id("rh_", id)) => {
                self.tell(
                    local,
                    json!({"type":"failed","message":"unexpected answer from Tachyon"}),
                );
                return;
            }
            Ok(host) if self.locals.contains_key(&local) && self.pairing.is_none() => host,
            Ok(_) => return,
            Err(message) => {
                self.tell(local, json!({"type":"failed","message":message}));
                return;
            }
        };
        // A fresh private key is 32 bytes from the system's generator.
        let secret = crate::cipher::generate()
            .ok()
            .and_then(|pair| <[u8; 32]>::try_from(pair.private).ok());
        let Some(secret) = secret else {
            self.tell(
                local,
                json!({"type":"failed","message":"could not create a code"}),
            );
            return;
        };
        use base64::Engine;
        let link = format!(
            "tachyon-ai://pi-remote?v=1&host={}&key={}&secret={}",
            host.id.as_deref().unwrap_or_default(),
            host.public_key,
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret)
        );
        self.host = Some(host);
        self.save();
        self.pairing = Some(Pairing {
            local,
            secret,
            since: Instant::now(),
            peer: None,
        });
        self.update_wanted();
        self.tell(local, json!({"type":"code","link":link}));
    }

    fn confirm(&mut self, local: u64, shown: Option<&str>, accept: bool) {
        let Some(pairing) = self
            .pairing
            .as_ref()
            .filter(|pairing| pairing.local == local)
        else {
            return;
        };
        let Some(peer) = pairing.peer else { return };
        let Some(Phone::Confirming {
            key, label, code, ..
        }) = self.phones.get(&peer)
        else {
            return;
        };
        // The answer is about the digits on the screen. Another phone may have
        // taken the place of the one that showed them.
        if accept && shown != Some(code) {
            return;
        }
        let (Some(host), true) = (&self.host, accept) else {
            self.end_pairing(false);
            return;
        };
        let (account, tenant) = (self.account.clone(), host.tenant.clone());
        let id = host.id.clone().unwrap_or_default();
        let (key, label, inputs) = (key.clone(), label.clone(), self.inputs.clone());
        tokio::spawn(async move {
            let result = account
                .pair(&tenant, &id, &label, &key)
                .await
                .and_then(|host| {
                    host.clients
                        .into_iter()
                        .find(|client| client.public_key == key && valid_id("rhp_", &client.id))
                        // The name the owner saw, whatever the server says.
                        .map(|client| store::Client {
                            id: client.id,
                            label,
                            public_key: key,
                        })
                        .ok_or_else(|| Error::Config("unexpected answer from Tachyon".into()))
                })
                .map_err(|error| error.to_string());
            let _ = inputs.send(Input::Paired(local, peer, result));
        });
    }

    fn paired(
        &mut self,
        local: u64,
        peer: u32,
        result: std::result::Result<store::Client, String>,
    ) {
        let client = match result {
            Ok(client) => client,
            Err(message) => {
                self.tell(local, json!({"type":"failed","message":message}));
                self.end_pairing(false);
                return;
            }
        };
        let current = self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.peer == Some(peer));
        let label = client.label.clone();
        if let Some(host) = self.host.as_mut().filter(|_| current) {
            host.clients
                .retain(|held| held.public_key != client.public_key);
            host.clients.push(client);
            self.save();
            self.waits_for_terminals = Instant::now();
            self.end_pairing(true);
            self.tell(local, json!({"type":"paired","label":label}));
        } else {
            // The phone left while the owner confirmed. It can pair again.
            self.tell(
                local,
                json!({"type":"failed","message":"the phone disconnected"}),
            );
        }
    }

    fn end_pairing(&mut self, accepted: bool) {
        let Some(pairing) = self.pairing.take() else {
            return;
        };
        self.pairing_ended = Some(Instant::now());
        if let Some(peer) = pairing.peer {
            let label = self.host.as_ref().map(|host| host.label.clone());
            if let Some(Phone::Confirming { channel, .. }) = self.phones.get_mut(&peer) {
                let message = if accepted {
                    json!({"type":"paired","label":label})
                } else {
                    json!({"type":"refused"})
                };
                if let Ok(frames) = channel.seal(message.to_string().as_bytes()) {
                    for frame in frames {
                        let _ = self.relay.send(Said::Frame { peer, frame });
                    }
                }
            }
            self.phones.remove(&peer);
            // An accepted phone leaves by itself once it has read the answer.
            if !accepted {
                let _ = self.relay.send(Said::Drop { peer });
            }
        }
        // `sweep` disconnects, once the phone has had time to read the answer.
    }

    // --- Phones ---

    fn relay_text(&mut self, value: &Value) {
        let peer = value["peer"]
            .as_u64()
            .and_then(|peer| u32::try_from(peer).ok());
        match (value["type"].as_str(), peer) {
            (Some("ready"), _) => {
                self.connected = true;
                self.problem = None;
            }
            (Some("joined"), Some(peer)) => self.joined(peer, value),
            (Some("left"), Some(peer)) => {
                self.phones.remove(&peer);
                if let Some(pairing) = self
                    .pairing
                    .as_mut()
                    .filter(|pairing| pairing.peer == Some(peer))
                {
                    pairing.peer = None;
                    let local = pairing.local;
                    self.tell(local, json!({"type":"left"}));
                }
                self.count_phones();
            }
            _ => {}
        }
    }

    fn joined(&mut self, peer: u32, value: &Value) {
        let Some(private) = self.host.as_ref().and_then(|host| host.private().ok()) else {
            return self.drop_phone(peer);
        };
        let handshake = match value["role"].as_str() {
            Some("pairing") => match &self.pairing {
                Some(pairing) if pairing.since.elapsed() < PAIRING_LIFETIME => {
                    Handshake::pairing(&private, &pairing.secret).map(|handshake| (handshake, None))
                }
                _ => return self.drop_phone(peer),
            },
            // The relay names the key; this Mac's own list admits it.
            Some("client") => {
                let known = value["key"].as_str().filter(|key| {
                    self.host
                        .as_ref()
                        .is_some_and(|host| host.client(key).is_some())
                });
                let Some((key, bytes)) =
                    known.and_then(|key| Some((key, crate::cipher::parse_key(key)?)))
                else {
                    return self.drop_phone(peer);
                };
                Handshake::paired(&private, &bytes)
                    .map(|handshake| (handshake, Some(key.to_owned())))
            }
            _ => return self.drop_phone(peer),
        };
        match handshake {
            Ok((handshake, key)) => {
                let shaking: Vec<(u32, Instant)> = self
                    .phones
                    .iter()
                    .filter_map(|(peer, phone)| match phone {
                        Phone::Shaking { since, .. } => Some((*peer, *since)),
                        _ => None,
                    })
                    .collect();
                if shaking.len() >= MOST_SHAKING
                    && let Some((oldest, _)) = shaking.iter().min_by_key(|(_, since)| *since)
                {
                    self.drop_phone(*oldest);
                }
                self.phones.insert(
                    peer,
                    Phone::Shaking {
                        handshake: Box::new(handshake),
                        key,
                        since: Instant::now(),
                    },
                );
            }
            Err(_) => self.drop_phone(peer),
        }
    }

    fn frame(&mut self, peer: u32, frame: &[u8]) {
        match self.phones.get_mut(&peer) {
            Some(Phone::Shaking { handshake, .. }) => {
                let Ok(step) = handshake.receive(frame) else {
                    return self.drop_phone(peer);
                };
                let finished = handshake.finished();
                if let Some(frame) = step.reply {
                    let _ = self.relay.send(Said::Frame { peer, frame });
                }
                if finished {
                    self.shaken(peer, &step.payload);
                }
            }
            Some(Phone::Ready { channel, key, .. }) => match channel.open(frame) {
                Ok(None) => {}
                Ok(Some(message)) => {
                    let key = key.clone();
                    match serde_json::from_slice::<Value>(&message) {
                        Ok(request) => self.request(peer, &key, &request),
                        Err(_) => self.drop_phone(peer),
                    }
                }
                Err(_) => self.drop_phone(peer),
            },
            // Nothing to say before the owner agreed.
            Some(Phone::Confirming { .. }) => self.drop_phone(peer),
            None => {}
        }
    }

    fn shaken(&mut self, peer: u32, payload: &[u8]) {
        let Some(Phone::Shaking { handshake, key, .. }) = self.phones.remove(&peer) else {
            return;
        };
        let (code, phone_key) = (handshake.code(), handshake.phone_key());
        let Ok(channel) = handshake.into_channel() else {
            return self.drop_phone(peer);
        };
        if let Some(key) = key {
            // One connection per phone: a new one takes over.
            let older: Vec<u32> = self
                .phones
                .iter()
                .filter(
                    |(_, phone)| matches!(phone, Phone::Ready { key: held, .. } if *held == key),
                )
                .map(|(peer, _)| *peer)
                .collect();
            for peer in older {
                self.drop_phone(peer);
            }
            self.phones.insert(
                peer,
                Phone::Ready {
                    channel,
                    key,
                    open: None,
                },
            );
            self.count_phones();
            return;
        }
        let label = serde_json::from_slice::<Value>(payload)
            .ok()
            .and_then(|value| value["label"].as_str().map(clean_label))
            .filter(|label| !label.is_empty());
        let (Some(pairing), Some(key), Some(label)) = (
            self.pairing
                .as_mut()
                .filter(|pairing| pairing.peer.is_none()),
            phone_key,
            label,
        ) else {
            return self.drop_phone(peer);
        };
        pairing.peer = Some(peer);
        let local = pairing.local;
        self.phones.insert(
            peer,
            Phone::Confirming {
                channel,
                key,
                label: label.clone(),
                code: code.clone(),
            },
        );
        self.tell(local, json!({"type":"confirm","label":label,"code":code}));
    }

    fn send(&mut self, peer: u32, message: &Value) {
        let Some(Phone::Ready { channel, .. }) = self.phones.get_mut(&peer) else {
            return;
        };
        match channel.seal(message.to_string().as_bytes()) {
            Ok(frames) => {
                for frame in frames {
                    let _ = self.relay.send(Said::Frame { peer, frame });
                }
            }
            Err(_) => self.drop_phone(peer),
        }
    }

    fn peer_of(&self, key: &str) -> Option<u32> {
        self.phones
            .iter()
            .find(|(_, phone)| matches!(phone, Phone::Ready { key: held, .. } if held == key))
            .map(|(peer, _)| *peer)
    }

    fn answer(&mut self, phone: &str, id: &Value, answer: Answer) {
        let reply = match answer {
            Ok(result) => json!({"id":id,"result":result}),
            Err((code, message)) => json!({"id":id,"error":{"code":code,"message":message}}),
        };
        if let Some(held) = id
            .as_str()
            .and_then(|id| self.replies.get_mut(phone)?.answers.get_mut(id))
        {
            *held = Some(reply.clone());
        }
        // The phone may have reconnected since it asked.
        if let Some(peer) = self.peer_of(phone) {
            self.send(peer, &reply);
        }
    }

    fn request(&mut self, peer: u32, phone: &str, request: &Value) {
        let id = &request["id"];
        let Some(text) = id.as_str().filter(|id| !id.is_empty() && id.len() <= 64) else {
            return self.drop_phone(peer);
        };
        let method = request["method"].as_str().unwrap_or_default();
        if matches!(
            method,
            "session.create"
                | "session.prompt"
                | "session.abort"
                | "session.model"
                | "approval.answer"
        ) {
            let replies = self.replies.entry(phone.to_owned()).or_default();
            if let Some(held) = replies.answers.get(text) {
                // Still running: its answer follows.
                if let Some(reply) = held.clone() {
                    self.send(peer, &reply);
                }
                return;
            }
            replies.answers.insert(text.to_owned(), None);
            replies.order.push_back(text.to_owned());
            if replies.order.len() > REMEMBERED
                && let Some(oldest) = replies.order.pop_front()
            {
                replies.answers.remove(&oldest);
            }
        }
        if let Some(answer) = self.perform(peer, phone, id, method, &request["params"]) {
            self.answer(phone, id, answer);
        }
    }

    /// `None` when the answer follows later.
    fn perform(
        &mut self,
        peer: u32,
        phone: &str,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Answer> {
        let session = params["session"].as_str().unwrap_or_default().to_owned();
        if matches!(method, "session.prompt" | "models.list" | "session.model")
            && self.must_wait(&session)
        {
            self.later.entry(session).or_default().push(Later {
                phone: phone.to_owned(),
                id: id.clone(),
                method: method.to_owned(),
                params: params.clone(),
            });
            return None;
        }
        match method {
            "hello" => {
                if params["protocol"] != 1 {
                    return Some(Err(("invalid", "update pi-rs or the app".into())));
                }
                let catalog = self.catalog.clone();
                let label = self.host.as_ref().map(|host| host.label.clone());
                let instance = self.instance.clone();
                self.beside(phone, id, move || {
                    let mut folders: Vec<PathBuf> = Vec::new();
                    for known in sessions(&catalog) {
                        if !folders.contains(&known.folder) && known.folder.is_dir() {
                            folders.push(known.folder);
                        }
                        if folders.len() == 30 {
                            break;
                        }
                    }
                    let folders: Vec<_> = folders
                        .iter()
                        .map(|folder| json!({"path":folder,"name":session::folder_name(folder)}))
                        .collect();
                    Ok(json!({
                        "protocol":1,"instance":instance,"label":label,
                        "version":env!("CARGO_PKG_VERSION"),"folders":folders
                    }))
                })
            }
            "sessions.list" => {
                let catalog = self.catalog.clone();
                let live: HashMap<String, Value> = self
                    .sessions
                    .iter()
                    .map(|(id, live)| (id.clone(), live.summary()))
                    .collect();
                self.beside(phone, id, move || {
                    let mut listed = live;
                    for known in sessions(&catalog) {
                        if listed.contains_key(&known.id) {
                            continue;
                        }
                        let summary = session::summary(
                            &known.id,
                            known.title.as_deref(),
                            &known.folder,
                            Some(known.modified),
                            "idle",
                            false,
                        );
                        listed.insert(known.id, summary);
                    }
                    let mut listed: Vec<Value> = listed.into_values().collect();
                    listed.sort_by_key(|session| std::cmp::Reverse(session["updated_at"].as_u64()));
                    listed.truncate(100);
                    Ok(json!({"sessions":listed}))
                })
            }
            "session.open" => Some(self.open(peer, &session, params)),
            "session.close" => {
                if let Some(Phone::Ready { open, .. }) = self.phones.get_mut(&peer)
                    && open.as_ref().is_some_and(|open| open.session == session)
                {
                    *open = None;
                }
                Some(Ok(json!({})))
            }
            "session.create" => self.create(phone, id, params),
            "session.prompt" => self.prompt(phone, id, &session, params),
            "session.abort" => Some(self.abort(&session)),
            "models.list" => self.models(phone, id, &session),
            "session.model" => self.select_model(phone, id, &session, params),
            "approval.answer" => Some(self.decide(phone, &session, params)),
            "session.diff" => {
                let folder = match self.live(&session) {
                    Ok(live) => live.folder.clone(),
                    Err(error) => return Some(Err(error)),
                };
                let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
                tokio::spawn(async move {
                    let answer = session::working_diff(folder)
                        .await
                        .map_err(|error| ("failed", error));
                    let _ = inputs.send(Input::Finished { phone, id, answer });
                });
                None
            }
            _ => Some(Err(("invalid", "unknown method".into()))),
        }
    }

    /// Read files without holding up other phones.
    fn beside(
        &self,
        phone: &str,
        id: &Value,
        work: impl FnOnce() -> Answer + Send + 'static,
    ) -> Option<Answer> {
        let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
        tokio::task::spawn_blocking(move || {
            let _ = inputs.send(Input::Finished {
                phone,
                id,
                answer: work(),
            });
        });
        None
    }

    /// The session, read from its file when nothing holds it yet.
    fn live(&mut self, id: &str) -> std::result::Result<&mut Live, (&'static str, String)> {
        let missing = || ("not_found", "this session no longer exists".to_owned());
        // Only a full ID that names a stored session: never a path or prefix.
        if uuid::Uuid::parse_str(id).is_err() {
            return Err(missing());
        }
        if !self.sessions.contains_key(id) {
            let catalog = self.catalog.clone();
            let live = tokio::task::block_in_place(|| {
                let path = path_of(&catalog, id).or_else(|| {
                    sessions(&catalog);
                    path_of(&catalog, id)
                })?;
                Live::load(&path).ok()
            })
            .filter(|live| live.id == id)
            .ok_or_else(missing)?;
            self.sessions.insert(id.to_owned(), live);
        }
        let live = self.sessions.get_mut(id).ok_or_else(missing)?;
        live.used = Instant::now();
        Ok(live)
    }

    fn open(&mut self, peer: u32, id: &str, params: &Value) -> Answer {
        let (epoch, after) = (params["epoch"].as_str(), params["after"].as_u64());
        let live = self.live(id)?;
        live.transcript.flush();
        let continued = epoch
            .zip(after)
            .and_then(|(epoch, after)| live.transcript.since(epoch, after));
        let reset = continued.is_none();
        let events: Vec<Value> = continued
            .unwrap_or_default()
            .into_iter()
            .map(|(_, event)| event)
            .collect();
        let answer = json!({
            "session":live.summary(),"epoch":live.transcript.epoch(),"seq":live.transcript.seq(),
            "reset":reset,
            "items":if reset { live.transcript.snapshot() } else { Vec::new() },
            "events":events,
            "approvals":live.asked.values().map(|asked| asked.shown.clone()).collect::<Vec<_>>(),
            "model":live.transcript.model.as_ref().map(|(provider, id)| json!({"provider":provider,"id":id}))
        });
        let seq = live.transcript.seq();
        if let Some(Phone::Ready { open, .. }) = self.phones.get_mut(&peer) {
            *open = Some(Open {
                session: id.to_owned(),
                seq,
            });
        }
        Ok(answer)
    }

    /// Send every phone the events of its open session it has not received.
    fn publish(&mut self) {
        let mut out = Vec::new();
        for (peer, phone) in &mut self.phones {
            let Phone::Ready {
                open: Some(open), ..
            } = phone
            else {
                continue;
            };
            let Some(live) = self.sessions.get(&open.session) else {
                continue;
            };
            let epoch = live.transcript.epoch();
            for (seq, event) in live.transcript.since(epoch, open.seq).unwrap_or_default() {
                out.push((
                    *peer,
                    json!({"event":event,"session":open.session,"epoch":epoch,"seq":seq}),
                ));
            }
            open.seq = live.transcript.seq();
        }
        for (peer, message) in out {
            self.send(peer, &message);
        }
        self.keep_awake();
    }

    /// The session was read again: its new epoch makes phones start over.
    fn reopen(&mut self, id: &str) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let before = live.transcript.seq();
        live.emit_state();
        for phone in self.phones.values_mut() {
            if let Phone::Ready {
                open: Some(open), ..
            } = phone
                && open.session == id
            {
                open.seq = before;
            }
        }
    }

    fn sessions_changed(&mut self) {
        let peers: Vec<u32> = self.phones.keys().copied().collect();
        for peer in peers {
            self.send(peer, &json!({"event":{"type":"sessions"}}));
        }
    }

    // --- Acting on a session ---

    fn create(&mut self, phone: &str, id: &Value, params: &Value) -> Option<Answer> {
        let folder = PathBuf::from(params["folder"].as_str().unwrap_or_default());
        let Some(text) = message_text(params) else {
            return Some(Err(("invalid", "write a message first".into())));
        };
        if names_a_command(text) {
            return Some(Err((
                "invalid",
                "commands that start with / run on the Mac only".into(),
            )));
        }
        // Only folders this Mac already uses with pi-rs.
        let catalog = self.catalog.clone();
        let known = tokio::task::block_in_place(|| {
            sessions(&catalog)
                .iter()
                .any(|known| known.folder == folder)
        });
        if !known || !folder.is_dir() {
            return Some(Err(("not_found", "this folder is not available".into())));
        }
        let session = uuid::Uuid::new_v4().to_string();
        let sender = match self.spawn(&session, &folder, false) {
            Ok(sender) => sender,
            Err(error) => return Some(Err(("failed", error.to_string()))),
        };
        self.sessions.insert(
            session.clone(),
            Live {
                id: session.clone(),
                // Its child reports the real path before anything needs it.
                path: PathBuf::new(),
                folder,
                transcript: Transcript::new(),
                driver: Driver::Child(sender),
                running: false,
                asked: indexmap::IndexMap::new(),
                allows_changes: false,
                used: Instant::now(),
                prompted: Some(Instant::now()),
            },
        );
        self.ask_child(&session, None, json!({"type":"get_state"}));
        // The first message waits until the session's file is known to ask.
        let first = (phone.to_owned(), id.clone(), text.to_owned());
        self.starting.insert(session, first);
        self.sessions_changed();
        None
    }

    fn spawn(&self, id: &str, folder: &Path, resume: bool) -> Result<mpsc::UnboundedSender<Value>> {
        let (inputs, session) = (self.inputs.clone(), id.to_owned());
        spawn(&self.pi, id, folder, resume, move |value| {
            let _ = inputs.send(Input::Child(session.clone(), value));
        })
    }

    /// Send a command to a session's child. The phone gets its answer.
    fn ask_child(&mut self, session: &str, phone: Option<(&str, &Value)>, mut command: Value) {
        let id = format!(
            "{}:{}",
            command["type"].as_str().unwrap_or_default(),
            uuid::Uuid::new_v4()
        );
        command["id"] = json!(id);
        if let Some((phone, request)) = phone {
            self.asked.insert(
                id,
                Request {
                    session: session.to_owned(),
                    phone: phone.to_owned(),
                    id: request.clone(),
                    steer: None,
                },
            );
        }
        if let Some(Live {
            driver: Driver::Child(sender),
            ..
        }) = self.sessions.get(session)
        {
            let _ = sender.send(command);
        }
    }

    /// Whether a process may still hold this session, or a terminal that
    /// already has it open may not have said so yet.
    fn must_wait(&self, id: &str) -> bool {
        match self.sessions.get(id).map(|live| &live.driver) {
            Some(Driver::Closing) => true,
            Some(Driver::None) | None => self.waits_for_terminals.elapsed() < TERMINALS_ARRIVE,
            _ => false,
        }
    }

    fn resume_later(&mut self) {
        let ready: Vec<String> = self
            .later
            .keys()
            .filter(|session| !self.must_wait(session))
            .cloned()
            .collect();
        for session in ready {
            for later in self.later.remove(&session).unwrap_or_default() {
                let Later {
                    phone,
                    id,
                    method,
                    params,
                } = later;
                // The phone may have been removed while it waited.
                if self
                    .host
                    .as_ref()
                    .is_none_or(|host| host.client(&phone).is_none())
                {
                    continue;
                }
                let peer = self.peer_of(&phone).unwrap_or(0);
                if let Some(answer) = self.perform(peer, &phone, &id, &method, &params) {
                    self.answer(&phone, &id, answer);
                }
            }
        }
    }

    /// Make sure something can advance the session.
    fn driven(&mut self, id: &str) -> std::result::Result<(), (&'static str, String)> {
        let live = self.live(id)?;
        if !matches!(live.driver, Driver::None) {
            return Ok(());
        }
        let folder = live.folder.clone();
        if !folder.is_dir() {
            return Err(("not_found", "the folder of this session is gone".into()));
        }
        let sender = self
            .spawn(id, &folder, true)
            .map_err(|error| ("failed", error.to_string()))?;
        if let Some(live) = self.sessions.get_mut(id) {
            live.driver = Driver::Child(sender);
        }
        Ok(())
    }

    fn prompt(&mut self, phone: &str, id: &Value, session: &str, params: &Value) -> Option<Answer> {
        let Some(text) = message_text(params) else {
            return Some(Err(("invalid", "write a message first".into())));
        };
        if names_a_command(text) {
            return Some(Err((
                "invalid",
                "commands that start with / run on the Mac only".into(),
            )));
        }
        if let Err(error) = self.driven(session) {
            return Some(Err(error));
        }
        let live = self.sessions.get_mut(session)?;
        let steer = matches!(live.driver, Driver::Terminal(_)).then_some(text);
        // Before pi-rs hears it: from now on, tools ask in this session.
        if !live.path.as_os_str().is_empty()
            && let Err(error) = Gate::new(&self.directory, &live.path).phone_speaks(steer)
        {
            return Some(Err(("failed", error.to_string())));
        }
        match live.driver {
            Driver::Terminal(local) => {
                self.ask_terminal(local, phone, id, json!({"type":"prompt","text":text}));
            }
            _ => {
                live.prompted = Some(Instant::now());
                self.ask_child(
                    session,
                    Some((phone, id)),
                    json!({"type":"prompt","message":text,"streamingBehavior":"steer"}),
                );
            }
        }
        None
    }

    fn ask_terminal(&mut self, local: u64, phone: &str, id: &Value, mut command: Value) {
        let own = uuid::Uuid::new_v4().to_string();
        command["id"] = json!(own);
        let session = self.held_by(local).unwrap_or_default();
        self.asked.insert(
            own,
            Request {
                session,
                phone: phone.to_owned(),
                id: id.clone(),
                steer: command["text"].as_str().map(str::to_owned),
            },
        );
        self.tell(local, command);
    }

    fn abort(&mut self, session: &str) -> Answer {
        let live = self.live(session)?;
        match live.driver {
            Driver::Terminal(local) => self.tell(local, json!({"type":"abort"})),
            Driver::Child(_) => self.ask_child(session, None, json!({"type":"abort"})),
            Driver::None | Driver::Closing => {}
        }
        Ok(json!({}))
    }

    fn models(&mut self, phone: &str, id: &Value, session: &str) -> Option<Answer> {
        if let Err(error) = self.driven(session) {
            return Some(Err(error));
        }
        match self.sessions.get(session)?.driver {
            Driver::Terminal(local) => {
                self.ask_terminal(local, phone, id, json!({"type":"models"}))
            }
            _ => self.ask_child(
                session,
                Some((phone, id)),
                json!({"type":"get_available_models"}),
            ),
        }
        None
    }

    fn select_model(
        &mut self,
        phone: &str,
        id: &Value,
        session: &str,
        params: &Value,
    ) -> Option<Answer> {
        let (Some(provider), Some(model)) = (params["provider"].as_str(), params["id"].as_str())
        else {
            return Some(Err(("invalid", "choose a model".into())));
        };
        if let Err(error) = self.driven(session) {
            return Some(Err(error));
        }
        let live = self.sessions.get(session)?;
        if live.running {
            return Some(Err(("busy", "wait until the current turn ends".into())));
        }
        match live.driver {
            Driver::Terminal(local) => self.ask_terminal(
                local,
                phone,
                id,
                json!({"type":"model","provider":provider,"model":model}),
            ),
            _ => self.ask_child(
                session,
                Some((phone, id)),
                json!({"type":"set_model","provider":provider,"modelId":model}),
            ),
        }
        None
    }

    fn decide(&mut self, phone: &str, session: &str, params: &Value) -> Answer {
        let decision = match params["decision"].as_str() {
            Some("allow_once") => Decision::AllowOnce,
            Some("allow_session") => Decision::AllowSession,
            Some("deny") => Decision::Deny,
            _ => return Err(("invalid", "unknown decision".into())),
        };
        let registered = self
            .host
            .as_ref()
            .is_some_and(|host| host.client(phone).is_some());
        let approval = params["approval"].as_str().unwrap_or_default();
        let gone = || ("not_found", "this request was already answered".to_owned());
        let live = self.sessions.get_mut(session).ok_or_else(gone)?;
        let asked = live.asked.get(approval).ok_or_else(gone)?;
        let open = asked.since.elapsed() < approval::TIMEOUT;
        let state = approval::Asked {
            registered,
            open,
            complete: asked.complete,
            file_change: asked.file_change,
        };
        let allowed = approval::may_run(state, decision, params["verified"] == true);
        if !allowed && decision != Decision::Deny {
            return Err(if open {
                (
                    "invalid",
                    "this request cannot be allowed from the phone".into(),
                )
            } else {
                gone()
            });
        }
        if decision == Decision::AllowSession {
            live.allows_changes = true;
        }
        let word = if allowed { "allowed" } else { "denied" };
        if let Some(dialog) = live.close(approval, word, "phone") {
            self.respond(session, &dialog, allowed);
        }
        Ok(json!({}))
    }

    /// Answer the worker's dialog. The worker accepts one answer per dialog.
    fn respond(&self, session: &str, dialog: &Value, allowed: bool) {
        match self.sessions.get(session).map(|live| &live.driver) {
            Some(Driver::Child(sender)) => {
                let _ = sender
                    .send(json!({"type":"extension_ui_response","id":dialog,"confirmed":allowed}));
            }
            Some(Driver::Terminal(local)) => {
                self.tell(
                    *local,
                    json!({"type":"answer","dialog":dialog,"allowed":allowed}),
                );
            }
            _ => {}
        }
    }

    // --- What a session does ---

    fn child(&mut self, id: &str, value: Option<Value>) {
        let Some(value) = value else {
            if let Some(live) = self.sessions.get_mut(id) {
                if live.running {
                    live.transcript
                        .notice("error", "The pi-rs process of this session stopped.");
                }
                live.settle();
                live.prompted = None;
                if matches!(live.driver, Driver::Child(_) | Driver::Closing) {
                    live.driver = Driver::None;
                }
            }
            self.fail_requests(id, "pi-rs stopped before it answered");
            self.sessions_changed();
            self.resume_later();
            return;
        };
        if value["type"] == NEVER_STARTED {
            let reason = value["reason"].as_str().unwrap_or_default();
            self.fail_requests(id, &format!("pi did not start: {reason}"));
        } else if value["type"] == "response" {
            self.child_answered(id, &value);
        } else {
            self.worker_event(id, &value);
        }
    }

    /// Whatever would have answered these is gone.
    fn fail_requests(&mut self, session: &str, reason: &str) {
        let lost: Vec<Request> = self
            .asked
            .extract_if(|_, request| request.session == session)
            .map(|(_, request)| request)
            .collect();
        if let Some((phone, id, _)) = self.starting.remove(session) {
            self.answer(&phone, &id, Err(("failed", reason.to_owned())));
        }
        for request in lost {
            let answer = Err(("failed", reason.to_owned()));
            self.answer(&request.phone, &request.id, answer);
        }
    }

    fn child_answered(&mut self, session: &str, value: &Value) {
        let own = value["id"].as_str().unwrap_or_default();
        if own.starts_with("get_state:") {
            if let Some(live) = self.sessions.get_mut(session) {
                // The phone started it. A terminal may open it later.
                let ready = match value["data"]["sessionFile"].as_str() {
                    Some(path) => {
                        live.path = path.into();
                        Gate::new(&self.directory, &live.path)
                            .phone_speaks(None)
                            .map_err(|error| error.to_string())
                    }
                    None => Err("pi-rs did not start a session".into()),
                };
                let model = &value["data"]["model"];
                if let (Some(provider), Some(id)) =
                    (model["provider"].as_str(), model["id"].as_str())
                {
                    live.transcript.select_model(provider, id);
                }
                if ready.is_err() {
                    live.driver = Driver::Closing;
                }
                if let Some((phone, id, text)) = self.starting.remove(session) {
                    match ready {
                        Ok(()) => self.ask_child(
                            session,
                            Some((&phone, &id)),
                            json!({"type":"prompt","message":text}),
                        ),
                        Err(error) => self.answer(&phone, &id, Err(("failed", error))),
                    }
                }
            }
            return;
        }
        let Some(Request {
            phone, id: request, ..
        }) = self.asked.remove(own)
        else {
            return;
        };
        if value["success"] != true {
            let message = value["error"]
                .as_str()
                .unwrap_or("pi-rs refused the request")
                .to_owned();
            self.answer(&phone, &request, Err(("failed", message)));
            return;
        }
        let answer = match own.split(':').next() {
            Some("prompt") => {
                let running = self.sessions.get(session).is_some_and(|live| live.running);
                json!({"session":session,"queued":running})
            }
            Some("get_available_models") => {
                let current = self
                    .sessions
                    .get(session)
                    .and_then(|live| live.transcript.model.clone());
                model_list(&value["data"], current)
            }
            Some("set_model") => {
                if let Some(live) = self.sessions.get_mut(session)
                    && let (Some(provider), Some(id)) = (
                        value["data"]["provider"].as_str(),
                        value["data"]["id"].as_str(),
                    )
                {
                    live.transcript.select_model(provider, id);
                }
                json!({})
            }
            _ => json!({}),
        };
        self.answer(&phone, &request, Ok(answer));
    }

    /// Events of a terminal's worker and of a child differ only in how they
    /// name the start of a run and streamed text.
    fn worker_event(&mut self, id: &str, value: &Value) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        live.used = Instant::now();
        match value["type"].as_str() {
            Some("record") => {
                let Ok(record) =
                    serde_json::from_value::<pi_rs_core::Record>(value["record"].clone())
                else {
                    return;
                };
                let title = live.transcript.title.clone();
                let applied = live.transcript.apply(&record);
                let renamed = title != live.transcript.title;
                if applied == Applied::Rebuild {
                    self.rebuild(id);
                }
                if renamed {
                    self.sessions_changed();
                }
            }
            Some("text_delta" | "text_item_delta") => {
                if let Some(text) = value["delta"].as_str() {
                    live.transcript.delta(text);
                }
            }
            Some("message_update") => {
                let update = &value["assistantMessageEvent"];
                if update["type"] == "text_delta"
                    && let Some(text) = update["delta"].as_str()
                {
                    live.transcript.delta(text);
                }
            }
            Some("agent_started" | "agent_start") => {
                live.prompted = None;
                if !std::mem::replace(&mut live.running, true) {
                    live.emit_state();
                }
                self.sessions_changed();
            }
            Some("agent_settled") => {
                live.settle();
                self.sessions_changed();
            }
            Some("error") => {
                let text = value["message"]
                    .as_str()
                    .unwrap_or("The run failed.")
                    .to_owned();
                live.transcript.notice("error", &text);
            }
            Some("extension_ui_request")
                if value["method"] == "confirm"
                    && value["title"] == DIALOG_TITLE
                    && matches!(live.driver, Driver::Child(_)) =>
            {
                let message = value["message"].as_str().unwrap_or_default().to_owned();
                if let Some(allowed) = live.ask(value["id"].clone(), &message) {
                    self.respond(id, &value["id"], allowed);
                }
            }
            // Only a question that a hook announced, not one that looks like it.
            Some("extension_ui_request") if matches!(live.driver, Driver::Terminal(_)) => {
                let known = value["title"]
                    .as_str()
                    .and_then(|title| self.announced.remove(title))
                    .filter(|(session, _)| session == id);
                if let Some((_, request)) = known
                    && let Some(allowed) = live.ask(value["id"].clone(), &request)
                {
                    self.respond(id, &value["id"], allowed);
                }
            }
            Some("extension_ui_request") => {
                match value["method"].as_str() {
                    Some("notify") => {
                        let text = value["message"].as_str().unwrap_or_default().to_owned();
                        live.transcript.notice("info", &text);
                    }
                    // The phone has no counterpart for other dialogs.
                    Some("select" | "confirm" | "input" | "editor" | "custom") => {
                        if let Driver::Child(sender) = &live.driver {
                            let _ = sender.send(json!({
                                "type":"extension_ui_response","id":value["id"],"cancelled":true
                            }));
                        }
                    }
                    _ => {}
                }
            }
            Some("extension_ui_cancelled") => live.close_dialog(&value["id"], "expired", "system"),
            _ => {}
        }
    }

    fn rebuild(&mut self, id: &str) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let path = live.path.clone();
        if let Ok(fresh) = tokio::task::block_in_place(|| Live::load(&path)) {
            live.transcript = fresh.transcript;
            self.reopen(id);
        }
    }

    // --- Housekeeping ---

    fn sweep(&mut self) {
        if self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.since.elapsed() > PAIRING_LIFETIME)
        {
            let local = self.pairing.as_ref().map(|pairing| pairing.local);
            self.end_pairing(false);
            if let Some(local) = local {
                self.tell(local, json!({"type":"failed","message":"the code expired"}));
            }
        }
        if self
            .pairing_ended
            .is_none_or(|ended| ended.elapsed() > Duration::from_secs(3))
        {
            self.update_wanted();
        }
        let stalled: Vec<u32> = self
            .phones
            .iter()
            .filter(|(_, phone)| {
                matches!(phone, Phone::Shaking { since, .. } if since.elapsed() > SHAKING_LIFETIME)
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in stalled {
            self.drop_phone(peer);
        }
        self.resume_later();
        let mut expired = Vec::new();
        for live in self.sessions.values_mut() {
            let old: Vec<String> = live
                .asked
                .iter()
                .filter(|(_, asked)| asked.since.elapsed() >= approval::TIMEOUT)
                .map(|(id, _)| id.clone())
                .collect();
            for id in old {
                if let Some(dialog) = live.close(&id, "expired", "system") {
                    expired.push((live.id.clone(), dialog));
                }
            }
        }
        for (session, dialog) in expired {
            self.respond(&session, &dialog, false);
        }
        let watched: Vec<String> = self
            .phones
            .values()
            .filter_map(|phone| match phone {
                Phone::Ready {
                    open: Some(open), ..
                } => Some(open.session.clone()),
                _ => None,
            })
            .collect();
        for live in self.sessions.values_mut() {
            if !live.busy()
                && matches!(live.driver, Driver::Child(_))
                && live.used.elapsed() > IDLE_CHILD
            {
                live.driver = Driver::Closing;
            }
        }
        self.sessions.retain(|id, live| {
            !matches!(live.driver, Driver::None)
                || watched.contains(id)
                || live.used.elapsed() < UNUSED_SESSION
        });
    }

    /// Keep the Mac from sleeping by itself while a phone's work runs.
    fn keep_awake(&mut self) {
        let phone = self
            .host
            .as_ref()
            .is_some_and(|host| !host.clients.is_empty());
        let busy = phone && self.sessions.values().any(|live| live.running);
        if !busy {
            if let Some(mut child) = self.awake.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        } else if self.awake.is_none() && cfg!(target_os = "macos") {
            self.awake = std::process::Command::new("/usr/bin/caffeinate")
                .args(["-i", "-w", &std::process::id().to_string()])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .ok();
        }
    }
}

pub(crate) fn model_list(data: &Value, current: Option<(String, String)>) -> Value {
    let models: Vec<_> = data["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let id = model["id"].as_str()?;
            Some(json!({
                "provider":model["provider"].as_str()?,"id":id,
                "name":model["name"].as_str().unwrap_or(id)
            }))
        })
        .collect();
    json!({
        "models":models,
        "current":current.map(|(provider, id)| json!({"provider":provider,"id":id}))
    })
}

fn message_text(params: &Value) -> Option<&str> {
    params["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty() && text.len() <= TEXT_LIMIT)
}

/// An extension's command runs its own code, which no approval covers. Paths
/// and skills are ordinary messages.
fn names_a_command(text: &str) -> bool {
    text.trim_start().strip_prefix('/').is_some_and(|rest| {
        let word = rest.split(char::is_whitespace).next().unwrap_or_default();
        !word.is_empty() && !word.contains('/') && !word.starts_with("skill:")
    })
}

/// What Tachyon calls a Mac or a phone. It goes into the code and onto the
/// screen, so nothing else is accepted.
fn valid_id(prefix: &str, id: &str) -> bool {
    id.strip_prefix(prefix).is_some_and(|rest| {
        rest.len() == 26
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    })
}

/// The `pi` to run until a terminal names its own. A version manager can put
/// another `pi` first on the path, so prefer the one installed with this program.
fn beside(program: Option<&Path>) -> PathBuf {
    program
        .map(|program| program.with_file_name("pi"))
        .filter(|pi| pi.is_file())
        .unwrap_or_else(|| "pi".into())
}

/// A phone chooses its own name; it must not redraw the terminal that shows it.
pub(crate) fn clean_label(label: &str) -> String {
    label
        .chars()
        .filter(|character| !character.is_control() && !matches!(character, '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        .take(60)
        .collect::<String>()
        .trim()
        .to_owned()
}

fn path_of(catalog: &Catalog, id: &str) -> Option<PathBuf> {
    let catalog = catalog
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    catalog
        .iter()
        .find(|(_, known)| known.as_ref().is_some_and(|known| known.id == id))
        .map(|(path, _)| path.clone())
}

/// Stored sessions, newest first. A file is read again only when it changed.
fn sessions(catalog: &Catalog) -> Vec<Known> {
    let root = store::agent_dir().join("sessions");
    let mut files: Vec<(SystemTime, PathBuf)> = std::fs::read_dir(&root)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .flat_map(|path| {
            if path.is_dir() {
                std::fs::read_dir(path)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|entry| entry.path())
                    .collect()
            } else {
                vec![path]
            }
        })
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
        })
        .filter_map(|path| Some((path.metadata().ok()?.modified().ok()?, path)))
        .collect();
    files.sort_by(|left, right| right.cmp(left));
    files.truncate(200);
    let mut catalog = catalog
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    catalog.retain(|path, _| files.iter().any(|(_, file)| file == path));
    for (modified, path) in &files {
        let fresh = catalog
            .get(path)
            .and_then(Option::as_ref)
            .is_some_and(|known| known.modified == *modified);
        if !fresh {
            let known = Live::load(path).ok().map(|live| Known {
                modified: *modified,
                id: live.id,
                title: live.transcript.title,
                folder: live.folder,
            });
            catalog.insert(path.clone(), known);
        }
    }
    files
        .iter()
        .filter_map(|(_, path)| catalog.get(path).cloned().flatten())
        // A session nobody wrote in is not worth showing.
        .filter(|known| known.title.is_some())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    struct World {
        hub: Hub,
        said: mpsc::UnboundedReceiver<Said>,
        _inputs: mpsc::UnboundedReceiver<Input>,
        _wants: watch::Receiver<Option<Host>>,
        _directory: tempfile::TempDir,
    }

    struct TestPhone {
        keys: crate::cipher::Keypair,
        key: String,
    }

    fn phone() -> TestPhone {
        let keys = crate::cipher::generate().unwrap();
        let key = crate::cipher::hex(&keys.public);
        TestPhone { keys, key }
    }

    impl World {
        fn new(phones: &[&TestPhone]) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let mut host = Host::new("Mac".into(), "tn".into()).unwrap();
            host.id = Some("rh".into());
            host.clients = phones
                .iter()
                .enumerate()
                .map(|(index, phone)| store::Client {
                    id: format!("rhp_{index}"),
                    label: "iPhone".into(),
                    public_key: phone.key.clone(),
                })
                .collect();
            let (wanted, wants) = watch::channel(None);
            let (relay, said) = mpsc::unbounded_channel();
            let (inputs, received) = mpsc::unbounded_channel();
            let hub = Hub {
                directory: directory.path().join("remote"),
                account: Account::new().unwrap(),
                host: Some(host),
                wanted,
                relay,
                inputs,
                locals: HashMap::new(),
                phones: HashMap::new(),
                replies: HashMap::new(),
                sessions: HashMap::new(),
                announced: HashMap::new(),
                pi: "pi".into(),
                starting: HashMap::new(),
                later: HashMap::new(),
                waits_for_terminals: Instant::now() - TERMINALS_ARRIVE,
                asked: HashMap::new(),
                pairing: None,
                pairing_ended: None,
                catalog: Catalog::default(),
                instance: "i".into(),
                connected: true,
                problem: None,
                awake: None,
            };
            Self {
                hub,
                said,
                _inputs: received,
                _wants: wants,
                _directory: directory,
            }
        }

        fn join(&mut self, peer: u32, phone: &TestPhone) -> bool {
            self.hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"client","key":phone.key}));
            if !self.hub.phones.contains_key(&peer) {
                return false;
            }
            let mac = crate::cipher::parse_key(&self.hub.host.as_ref().unwrap().public_key);
            let mut state = crate::cipher::tests::phone(&phone.keys.private, mac.as_ref(), None);
            let mut buffer = vec![0; 1024];
            let length = state.write_message(&[], &mut buffer).unwrap();
            self.hub.frame(peer, &buffer[..length]);
            matches!(self.hub.phones.get(&peer), Some(Phone::Ready { .. }))
        }

        /// A session that a terminal has open and that waits for permission.
        fn waiting_session(&mut self, tool: &str) -> (String, mpsc::UnboundedReceiver<Value>) {
            let (sender, terminal) = mpsc::unbounded_channel();
            self.hub.locals.insert(1, sender);
            let mut live = Live {
                id: "s".into(),
                path: "/s.jsonl".into(),
                folder: "/".into(),
                transcript: Transcript::new(),
                driver: Driver::Terminal(1),
                running: true,
                asked: indexmap::IndexMap::new(),
                allows_changes: false,
                used: Instant::now(),
                prompted: None,
            };
            let request = json!({"toolName":tool,"args":{"command":"make"}}).to_string();
            assert_eq!(live.ask(json!("d"), &request), None);
            let approval = live.asked.keys().next().unwrap().clone();
            self.hub.sessions.insert("s".into(), live);
            (approval, terminal)
        }

        fn session_file(&self) -> PathBuf {
            let path = self._directory.path().join("session.jsonl");
            let mut session = pi_rs_core::Session::open(&path).unwrap();
            session
                .set_working_directory(self._directory.path())
                .unwrap();
            path
        }

        fn answers(&mut self, phone: &TestPhone, id: &str) -> Option<Value> {
            self.hub.replies[&phone.key].answers[id].clone()
        }
    }

    fn answer(id: &str, approval: &str, verified: bool) -> Value {
        json!({"id":id,"method":"approval.answer","params":{
            "session":"s","approval":approval,"decision":"allow_once","verified":verified
        }})
    }

    #[test]
    fn only_phones_on_this_macs_list_connect() {
        let (known, stranger) = (phone(), phone());
        let mut world = World::new(&[&known]);
        // Even when the server lets it through.
        assert!(!world.join(1, &stranger));
        assert!(matches!(world.said.try_recv(), Ok(Said::Drop { peer: 1 })));
        assert!(world.join(2, &known));
        // A relay that names another phone's key does not help either.
        let named = TestPhone {
            keys: stranger.keys,
            key: known.key,
        };
        world
            .hub
            .relay_text(&json!({"type":"joined","peer":3,"role":"client","key":named.key}));
        let mac = crate::cipher::parse_key(&world.hub.host.as_ref().unwrap().public_key);
        let mut state = crate::cipher::tests::phone(&named.keys.private, mac.as_ref(), None);
        let mut buffer = vec![0; 1024];
        let length = state.write_message(&[], &mut buffer).unwrap();
        world.hub.frame(3, &buffer[..length]);
        assert!(!world.hub.phones.contains_key(&3));
    }

    #[test]
    fn the_server_can_remove_phones_but_not_add_them() {
        let (kept, removed, added) = (phone(), phone(), phone());
        let mut world = World::new(&[&kept, &removed]);
        assert!(world.join(1, &kept) && world.join(2, &removed));
        world
            .hub
            .listed(Some(vec![kept.key.clone(), added.key.clone()]));
        assert_eq!(world.hub.phones.keys().copied().collect::<Vec<_>>(), [1]);
        assert!(!world.join(3, &added));
        assert!(!world.join(4, &removed));
        let saved = store::load(&world.hub.directory).unwrap().unwrap();
        assert_eq!(saved.clients.len(), 1);
        // The Mac itself was removed: nobody is left.
        world.hub.listed(None);
        assert!(world.hub.phones.is_empty() && !world.join(5, &kept));
    }

    #[test]
    fn a_repeated_answer_acts_once() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (approval, mut terminal) = world.waiting_session("bash");
        world
            .hub
            .request(1, &owner.key, &answer("a", &approval, false));
        assert_eq!(
            world.answers(&owner, "a").unwrap()["error"]["code"],
            "invalid"
        );
        assert!(terminal.try_recv().is_err());
        for _ in 0..3 {
            world
                .hub
                .request(1, &owner.key, &answer("b", &approval, true));
        }
        world
            .hub
            .request(1, &owner.key, &answer("c", &approval, true));
        assert!(world.answers(&owner, "b").unwrap()["result"].is_object());
        assert_eq!(
            world.answers(&owner, "c").unwrap()["error"]["code"],
            "not_found"
        );
        assert_eq!(
            terminal.try_recv().unwrap(),
            json!({"type":"answer","dialog":"d","allowed":true})
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn a_removed_phone_cannot_answer() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (approval, mut terminal) = world.waiting_session("bash");
        world.hub.host.as_mut().unwrap().clients.clear();
        world
            .hub
            .request(1, &owner.key, &answer("a", &approval, true));
        assert_eq!(
            world.answers(&owner, "a").unwrap()["error"]["code"],
            "invalid"
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn a_terminal_gets_a_session_that_a_child_only_kept() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let _ = world.waiting_session("bash");
        let path = world.session_file();
        let id = Live::load(&path).unwrap().id;
        let mut live = world.hub.sessions.remove("s").unwrap();
        let (child, mut commands) = mpsc::unbounded_channel();
        live.driver = Driver::Child(child);
        world.hub.sessions.insert(id.clone(), live);
        let (sender, mut other) = mpsc::unbounded_channel();
        world.hub.locals.insert(2, sender);
        let open = json!({"type":"open","path":path});
        world.hub.local(2, &open);
        assert_eq!(other.try_recv().unwrap()["type"], "unavailable");
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        world.hub.sessions.get_mut(&id).unwrap().settle();
        world.hub.local(2, &open);
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        world.hub.child(&id, None);
        world.hub.local(2, &open);
        assert!(matches!(
            world.hub.sessions[&id].driver,
            Driver::Terminal(2)
        ));
    }

    #[test]
    fn a_message_from_the_phone_makes_its_session_ask_first() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (_, mut terminal) = world.waiting_session("bash");
        let path = world.session_file();
        let id = uuid::Uuid::new_v4().to_string();
        let mut live = world.hub.sessions.remove("s").unwrap();
        (live.id, live.path) = (id.clone(), path.clone());
        world.hub.sessions.insert(id.clone(), live);
        let gate = Gate::new(&world.hub.directory, &path);
        assert!(!gate.asks());
        let prompt = |request: &str| json!({"id":request,"method":"session.prompt","params":{"session":id,"text":"hi"}});
        world.hub.request(1, &owner.key, &prompt("a"));
        assert_eq!(world.answers(&owner, "a"), None);
        let said = terminal.try_recv().unwrap();
        assert_eq!(said["type"], "prompt");
        assert!(gate.asks());
        // It may have joined the running turn until the terminal says no.
        gate.typed_locally(1).unwrap();
        assert!(gate.asks());
        world.hub.local(
            1,
            &json!({"type":"reply","id":said["id"],"result":{"queued":false}}),
        );
        gate.typed_locally(1).unwrap();
        assert!(!gate.asks());
        // What cannot be written down is not passed on.
        std::fs::remove_dir_all(world.hub.directory.join("asks")).unwrap();
        std::fs::write(world.hub.directory.join("asks"), "").unwrap();
        world.hub.request(1, &owner.key, &prompt("b"));
        assert_eq!(
            world.answers(&owner, "b").unwrap()["error"]["code"],
            "failed"
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn only_an_announced_question_reaches_the_phone() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let _ = world.waiting_session("bash");
        world.hub.sessions.get_mut("s").unwrap().settle();
        let (sender, mut hook) = mpsc::unbounded_channel();
        world.hub.locals.insert(2, sender);
        let dialog = |title: &str| {
            json!({"type":"event","value":{
                "type":"extension_ui_request","id":"q","method":"select","title":title,"options":["No","Yes"]
            }})
        };
        world.hub.local(1, &dialog("t"));
        assert!(world.hub.sessions["s"].asked.is_empty());
        world.hub.local(
            2,
            &json!({"type":"ask","path":"/s.jsonl","title":"t",
            "request":{"toolName":"bash","args":{"command":"make"}}}),
        );
        assert_eq!(hook.try_recv().unwrap()["allowed"], false);
        world.hub.local(1, &dialog("other"));
        assert!(world.hub.sessions["s"].asked.is_empty());
        world.hub.local(1, &dialog("t"));
        assert_eq!(world.hub.sessions["s"].asked.len(), 1);
    }

    #[test]
    fn a_message_that_was_just_sent_keeps_its_process() {
        let mut world = World::new(&[]);
        let _ = world.waiting_session("bash");
        let (child, _commands) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        live.used = Instant::now() - IDLE_CHILD * 2;
        live.prompted = Some(Instant::now());
        world.hub.sweep();
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Child(_)));
    }

    #[test]
    fn a_phone_name_cannot_control_the_terminal() {
        assert_eq!(clean_label("iPhone\u{1b}[2J\n\u{202e}x"), "iPhone[2Jx");
        assert_eq!(clean_label("\u{7}"), "");
        assert_eq!(clean_label(&"a".repeat(100)).len(), 60);
    }

    #[test]
    fn only_a_message_with_text_is_sent() {
        assert_eq!(message_text(&json!({"text":" a"})), Some(" a"));
        for params in [
            json!({}),
            json!({"text":" \n"}),
            json!({"text":"a".repeat(TEXT_LIMIT + 1)}),
        ] {
            assert_eq!(message_text(&params), None);
        }
    }

    #[test]
    fn a_child_that_ends_late_does_not_end_the_next_one() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let _ = world.waiting_session("bash");
        let (child, _commands) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        live.used = Instant::now() - IDLE_CHILD * 2;
        world.hub.sweep();
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Closing));
        let prompt =
            json!({"id":"p","method":"session.prompt","params":{"session":"s","text":"hi"}});
        world.hub.request(1, &owner.key, &prompt);
        // It waits for the old process instead of starting a second one.
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Closing));
        assert_eq!(world.answers(&owner, "p"), None);
        assert_eq!(world.hub.later["s"].len(), 1);
        world.hub.child("s", None);
        assert!(world.hub.later.is_empty());
    }

    #[test]
    fn a_yes_is_about_the_digits_on_the_screen() {
        let mut world = World::new(&[]);
        let (sender, mut screen) = mpsc::unbounded_channel();
        world.hub.locals.insert(1, sender);
        let secret = [7; 32];
        world.hub.pairing = Some(Pairing {
            local: 1,
            secret,
            since: Instant::now(),
            peer: None,
        });
        let mut shake = |peer: u32| {
            world
                .hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"pairing"}));
            let phone = phone();
            let mut state = crate::cipher::tests::phone(&phone.keys.private, None, Some(&secret));
            let mut buffer = vec![0; 1024];
            let length = state.write_message(&[], &mut buffer).unwrap();
            world.hub.frame(peer, &buffer[..length]);
            let reply = loop {
                match world.said.try_recv().unwrap() {
                    Said::Frame { frame, .. } => break frame,
                    Said::Drop { .. } => {}
                }
            };
            state.read_message(&reply, &mut vec![0; 1024]).unwrap();
            let length = state
                .write_message(br#"{"label":"iPhone"}"#, &mut buffer)
                .unwrap();
            world.hub.frame(peer, &buffer[..length]);
            let shown = screen.try_recv().unwrap();
            assert_eq!(shown["type"], "confirm");
            world
                .hub
                .relay_text(&json!({"type":"left","peer":if peer == 1 { 1 } else { 99 }}));
            let _ = screen.try_recv();
            shown["code"].as_str().unwrap().to_owned()
        };
        let first = shake(1);
        let second = shake(2);
        assert_ne!(first, second);
        // No network task starts for a stale answer: it needs a runtime.
        world
            .hub
            .local(1, &json!({"type":"confirm","accept":true,"code":first}));
        world.hub.local(1, &json!({"type":"confirm","accept":true}));
        assert!(world.hub.pairing.is_some());
    }

    #[test]
    fn unfinished_connections_are_few_and_short() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        for peer in 1..=50 {
            world
                .hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"client","key":owner.key}));
        }
        assert_eq!(world.hub.phones.len(), MOST_SHAKING);
        for phone in world.hub.phones.values_mut() {
            if let Phone::Shaking { since, .. } = phone {
                *since = Instant::now() - SHAKING_LIFETIME * 2;
            }
        }
        world.hub.sweep();
        assert!(world.hub.phones.is_empty());
    }

    #[test]
    fn commands_and_foreign_ids_are_refused() {
        for text in ["/deploy", " /plan now", "/a"] {
            assert!(names_a_command(text), "{text}");
        }
        for text in ["/Users/me/a.rs is wrong", "/skill:review", "a /b", "/ x"] {
            assert!(!names_a_command(text), "{text}");
        }
        assert!(valid_id("rh_", &format!("rh_{}", "a1".repeat(13))));
        // As the server names a phone.
        assert!(valid_id("rhp_", "rhp_01mapprv0a7x1v2cm94f62nyaf"));
        for id in [
            "rh_x&key=1&secret=2",
            "rh_",
            "\u{1b}[2J",
            &format!("rh_{}", "A".repeat(26)),
        ] {
            assert!(!valid_id("rh_", id), "{id}");
        }
    }

    #[test]
    fn the_pi_beside_this_program_comes_first() {
        let folder = tempfile::tempdir().unwrap();
        let program = folder.path().join("pi-remote");
        assert_eq!(beside(Some(&program)), PathBuf::from("pi"));
        std::fs::write(folder.path().join("pi"), "").unwrap();
        assert_eq!(beside(Some(&program)), folder.path().join("pi"));
    }
}
