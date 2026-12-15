//! The server's resources: what makes its game, like FiveM's. A resource
//! is a folder in `--resources` (default `resources/`) with a
//! `resource.toml`:
//!
//! ```toml
//! description = "Text chat"
//! version = "1.0"
//! server_scripts = ["server.luau"]   # run here
//! client_scripts = ["client.luau"]   # sent to every player and run in their game
//! files = ["colours.json"]           # more files for the client scripts (`files.read`)
//! ```
//!
//! Every resource in the folder starts with the server (in name order;
//! `autostart = false` keeps one off). The console starts, stops and
//! restarts them (`resources`, `start <name>`, `stop <name>`, `restart
//! <name>`, `refresh` to look for new ones); a restart sends players the
//! new client scripts at once.
//!
//! Server scripts run in `sixm-script`'s sandbox (no files, no network, a
//! time and memory limit) on a thread of their own, with these besides the
//! common ones (`docs/resources.md` has them all):
//! - `net.emit(target, name, ...)`: an event to player `target`'s client
//!   scripts (-1: everyone's);
//! - `players()`, `player(id)` (`{id, name, key, pos}`), `notice(id, text)`,
//!   `kick(id, reason)`, `is_admin(id)` (the console, id 0, is);
//! - `store.get(key)`, `store.set(key, value)`: kept between runs.
//! - `set_zone(id, n)`: moves a player to zone `n`, a separate copy of the
//!   world (players and cars are seen only within one); `player(id).zone`;
//! - `world.get()`, `world.set_time("21:30")`, `world.set_minute_ms(ms)`,
//!   `world.set_weather(name, instant)`: the time and weather, for everyone;
//! - `commands()`: every resource's commands (`{name, help, restricted,
//!   resource, usage, details}`), for suggestions and `/help <command>`;
//! - `execute(line)`: runs a command as the console;
//! - `emit(name, ...)` reaches every resource (after the running handler);
//! - events `player_joined(player)`, `player_left(player)`,
//!   `player_died(player, death)`, `player_respawned(player)`,
//!   `resource_started(name)`, and `impact(from, impact)` when a player hits,
//!   shoots or shoves someone else's entity (returning `false` cancels it).
//!
//! A command line from a player (`/name args` they typed that no client
//! script took) runs the resource command `name` with the player as the
//! source; a `restricted` one only for the console and admins
//! (`admins.txt`, `--admin <key>` or the console's `admin add`: a player's
//! public key, or on a server that requires Fluxer their account,
//! `fluxer:<id>`).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use larp_net::server::{Handle, Scripts, Target, VOICE_RESOURCE, VoicePolicy};
use larp_net::{Bundle, Impact, PlayerInfo};
use mlua::{Value, Variadic};
use serde::Deserialize;
use sixm_script::{Engine, Json, Limits, Rest, Vm, to_json};

mod fivem;

mod registry;
mod places;
mod areas;
mod projection;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Manifest {
    #[serde(default)]
    description: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    server_scripts: Vec<String>,
    #[serde(default)]
    client_scripts: Vec<String>,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    ui_page: Option<String>,
    #[serde(default = "yes")]
    autostart: bool,
    #[serde(default)]
    voice: Option<VoiceManifest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VoiceManifest { whisper_m: f32, normal_m: f32, shout_m: f32 }

impl Manifest {
    fn voice_policy(&self, name: &str) -> Result<Option<VoicePolicy>, String> {
        match (name == VOICE_RESOURCE, &self.voice) {
            (true, Some(v)) if !self.client_scripts.is_empty() => {
                VoicePolicy::new(v.whisper_m, v.normal_m, v.shout_m).map(Some)
                    .ok_or_else(|| "voice distances must be ordered and between 1 and 120 m".into())
            }
            (true, _) => Err("voice needs a [voice] policy and a client script".into()),
            (false, Some(_)) => Err("[voice] is reserved for the voice resource".into()),
            (false, None) => Ok(None),
        }
    }
}

fn yes() -> bool {
    true
}

/// Which engine a resource runs in, from its scripts' extensions: all `.js`
/// is JavaScript, all `.luau`/`.lua` (or none) is Luau, a mix is refused.
fn engine_of(manifest: &Manifest) -> Result<Engine, String> {
    let (mut js, mut luau) = (false, false);
    for p in manifest.server_scripts.iter().chain(&manifest.client_scripts) {
        if p.ends_with(".js") {
            js = true;
        } else if p.ends_with(".luau") || p.ends_with(".lua") {
            luau = true;
        }
    }
    match (js, luau) {
        (true, true) => Err("a resource's scripts must be all .luau or all .js, not a mix".into()),
        (true, false) => Ok(Engine::Js),
        _ => Ok(Engine::Luau),
    }
}

/// What reaches the scripts' thread.
enum In {
    Joined(PlayerInfo),
    Left(PlayerInfo),
    Died { player: PlayerInfo, killer: Option<u32>, weapon: u64 },
    Respawned(PlayerInfo),
    Event { from: u32, name: String, args: Vec<Json> },
    Command { from: u32, session: u64, queued: Instant, line: String },
    /// A console line, and where its answer goes.
    Console(String, Instant, mpsc::Sender<String>),
    /// Answered once everything sent before it has been handled.
    Settle(mpsc::Sender<()>),
    /// An impact for the resources to pass or cancel, and where the verdict goes.
    Impact { from: u32, impact: Impact, verdict: tokio::sync::oneshot::Sender<bool> },
}

/// The server's side of [`Scripts`]: hands everything to the scripts'
/// thread.
struct ToThread(mpsc::Sender<In>);

impl Scripts for ToThread {
    fn joined(&self, player: &PlayerInfo) {
        let _ = self.0.send(In::Joined(player.clone()));
    }
    fn left(&self, player: &PlayerInfo) {
        let _ = self.0.send(In::Left(player.clone()));
    }
    fn died(&self, player: &PlayerInfo, killer: Option<u32>, weapon: u64) {
        let _ = self.0.send(In::Died { player: player.clone(), killer, weapon });
    }
    fn respawned(&self, player: &PlayerInfo) {
        let _ = self.0.send(In::Respawned(player.clone()));
    }
    fn event(&self, from: u32, name: String, args: Vec<Json>) {
        let _ = self.0.send(In::Event { from, name, args });
    }
    fn command(&self, _from: u32, _line: String) {} // Require a connection on player commands.
    fn session_command(&self, from: u32, session: u64, line: String) {
        let _ = self.0.send(In::Command { from, session, queued: Instant::now(), line });
    }
    fn impact(&self, from: u32, impact: Impact, verdict: tokio::sync::oneshot::Sender<bool>) {
        // A send that fails drops the verdict's sender: the server lets the impact go on.
        let _ = self.0.send(In::Impact { from, impact, verdict });
    }
}

/// The players' keys that may run restricted commands, shared with the
/// console (which adds and removes them while the server runs).
pub type Admins = Arc<RwLock<HashSet<String>>>;

/// Whether the player with `key` (and Fluxer account `fluxer`, where this
/// server requires Fluxer) is an admin.
pub fn admin_key(admins: &Admins, key: &str, fluxer: Option<&larp_net::fluxer::Account>) -> bool {
    larp_net::server::is_admin(&admins.read().unwrap_or_else(|e| e.into_inner()), key, fluxer)
}

/// The resources' thread, for the console.
pub struct Resources {
    tx: mpsc::Sender<In>,
}

impl Resources {
    /// Loads the resources in `dir` and starts their thread; the server
    /// tells it of players from now on.
    pub fn start(server: &larp_net::server::Server, dir: PathBuf, admins: Admins, log: impl Fn(String) + Send + 'static) -> Resources {
        Self::configured(
            crate::database::Engine::new(dir.join("../data"), Default::default()),
            server,
            dir,
            admins,
            log,
        )
    }
    pub fn configured(
        db: crate::database::Engine,
        server: &larp_net::server::Server,
        dir: PathBuf,
        admins: Admins,
        log: impl Fn(String) + Send + 'static,
    ) -> Resources {
        let (tx, rx) = mpsc::channel();
        server.set_scripts(Arc::new(ToThread(tx.clone())));
        let handle = server.handle();
        std::thread::Builder::new()
            .name("sixm-resources".into())
            .spawn(move || Host::new(db, handle, dir, admins, Box::new(log)).run(rx))
            .expect("the resources' thread");
        Resources { tx }
    }

    /// Runs a console line that is not the server's own (resources, start,
    /// a resource's command). Waits for the answer (at most 2 s).
    pub fn console(&self, line: &str) -> String {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(In::Console(line.to_owned(), Instant::now(), tx)).is_err() {
            return "the resources' thread is gone".into();
        }
        rx.recv_timeout(Duration::from_secs(2)).unwrap_or_else(|_| "(no answer)".into())
    }

    /// Waits until the resources have handled all they were told so far, such
    /// as `player_left`: what they store in it is asked for by then.
    pub fn settle(&self, within: Duration) -> bool {
        let (tx, rx) = mpsc::channel();
        self.tx.send(In::Settle(tx)).is_ok() && rx.recv_timeout(within).is_ok()
    }
}

/// What scripts asked for that needs every resource: done after the call.
enum Later {
    Local(String, Vec<Json>),
    /// An event for every resource but the one it came from, which had it.
    Others(String, String, Vec<Json>),
    Execute(String),
}

// One token per load, including server-only resources and failed starts.
struct Cars(Handle, Arc<()>);
impl Drop for Cars {
    fn drop(&mut self) { self.0.stop_cars(&self.1); }
}

struct Running {
    db: crate::database::Session,
    lease: registry::Lease,
    _cars: Cars,
    vm: Vm,
    manifest: Manifest,
    has_client: bool,
}

struct Host {
    db: crate::database::Engine,
    session: std::rc::Rc<std::cell::Cell<Option<(Option<u64>, Instant)>>>,
    handle: Handle,
    dir: PathBuf,
    admins: Admins,
    log: Arc<dyn Fn(String) + Send>,
    world: registry::World,
    projection: projection::Projection,
    places: places::Sampler,
    running: BTreeMap<String, Running>,
    later: std::rc::Rc<std::cell::RefCell<Vec<Later>>>,
    /// Every resource's commands, kept for `commands()`, with the resource
    /// each is from.
    commands: std::rc::Rc<std::cell::RefCell<Vec<(sixm_script::CommandInfo, String)>>>,
}

/// A path in a manifest: relative, inside the resource.
fn inside(resource: &Path, path: &str) -> Result<PathBuf, String> {
    let p = Path::new(path);
    if path.is_empty() || p.is_absolute() || p.components().any(|c| !matches!(c, std::path::Component::Normal(_))) {
        return Err(format!("`{path}`: give a path inside the resource (no `..`, not absolute)"));
    }
    Ok(resource.join(p))
}

fn read(resource: &Path, path: &str) -> Result<String, String> {
    std::fs::read_to_string(inside(resource, path)?).map_err(|e| format!("{path}: {e}"))
}

/// Loads one declared UI asset. No symlink/junction may turn the resource into
/// a mount of a different directory, and an oversized file is not read in full.
fn ui_asset(resource: &Path, path: &str, remaining: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;
    if !sixm_script::nui::valid_path(path) {
        return Err(format!("unsupported UI asset: {path}"));
    }
    let root = resource.canonicalize().map_err(|e| e.to_string())?;
    let real = inside(resource, path)?
        .canonicalize()
        .map_err(|e| format!("{path}: {e}"))?;
    if !real.starts_with(root) || !real.is_file() {
        return Err("UI asset outside resource or not a file".into());
    }
    let f = std::fs::File::open(real).map_err(|e| e.to_string())?;
    let mut bytes = Vec::new();
    f.take((remaining + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > remaining {
        return Err("NUI resource exceeds bundle limit".into());
    }
    Ok(bytes)
}

fn client_bundle(name: &str, dir: &Path, manifest: &Manifest, fx: Option<&fivem::Fx>) -> Result<Bundle, String> {
    use sixm_script::nui;
    let mut files = BTreeMap::new();
    if manifest
        .files
        .iter()
        .chain(&manifest.client_scripts)
        .any(|s| s.eq_ignore_ascii_case(nui::INDEX) || s.eq_ignore_ascii_case(sixm_script::fivem::INDEX))
    {
        return Err("reserved NUI metadata filename".into());
    }
    for p in &manifest.client_scripts {
        files.insert(p.clone(), read(dir, p)?);
    }
    if let Some(page) = &manifest.ui_page {
        let mut assets = BTreeMap::new();
        let mut remaining = larp_net::proto::MAX_BUNDLE;
        for p in std::iter::once(page).chain(manifest.files.iter().filter(|p| *p != page)) {
            if assets.len() >= nui::MAX_FILES {
                return Err("too many NUI assets".into());
            }
            let bytes = ui_asset(dir, p, remaining)?;
            remaining -= bytes.len();
            if assets.insert(p.clone(), bytes).is_some() {
                return Err("duplicate NUI asset".into());
            }
        }
        nui::package(page, assets, &mut files)?;
    } else {
        for p in &manifest.files {
            files.insert(p.clone(), read(dir, p)?);
        }
    }
    if let Some(fx) = fx {
        for p in &fx.texts {
            files.insert(p.clone(), read(dir, p)?);
        }
        let info = serde_json::to_string(&fx.said.info("client")).map_err(|e| e.to_string())?;
        files.insert(sixm_script::fivem::INDEX.into(), info);
    }
    let bundle = Bundle::new(name, manifest.client_scripts.clone(), files);
    if bundle.size() > larp_net::proto::MAX_BUNDLE {
        return Err(format!(
            "its client files come to {} KiB, more than {} KiB",
            bundle.size() / 1024,
            larp_net::proto::MAX_BUNDLE / 1024
        ));
    }
    Ok(bundle)
}

/// A resource's name: what its folder is called, plain.
fn good_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 48 && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

impl Host {
    fn new(
        db: crate::database::Engine,
        handle: Handle,
        dir: PathBuf,
        admins: Admins,
        log: Box<dyn Fn(String) + Send>,
    ) -> Host {
        Host {
            db,
            session: Default::default(),
            handle,
            dir,
            admins,
            log: Arc::from(log),
            world: registry::World::default(),
            projection: Default::default(),
            places: Default::default(),
            running: BTreeMap::new(),
            later: Default::default(),
            commands: Default::default(),
        }
    }

    fn say(&self, line: String) {
        (self.log)(line);
    }

    /// The resources in the folder, by name, with whether they start on
    /// their own.
    fn found(&self) -> Vec<(String, bool)> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.dir) else { return out };
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let manifest = e.path().join("resource.toml");
            if good_name(&name) && manifest.is_file() {
                let auto = std::fs::read_to_string(&manifest).ok().and_then(|t| toml::from_str::<Manifest>(&t).ok()).is_none_or(|m| m.autostart);
                out.push((name, auto));
            } else if good_name(&name) && fivem::file(&e.path()).is_some() {
                out.push((name, true));
            }
        }
        out.sort();
        out
    }

    fn run(mut self, rx: mpsc::Receiver<In>) {
        let found = self.found();
        if found.is_empty() {
            self.say(format!("resources: none in {} (a folder per resource, with a resource.toml or a FiveM fxmanifest.lua)", self.dir.display()));
        }
        for (name, auto) in found {
            if auto {
                let said = self.start(&name);
                self.say(said);
            }
        }
        let mut next_database = 0usize;
        loop {
            match rx.recv_timeout(Duration::from_millis(20)) {
                Ok(i @ In::Settle(_)) => {
                    self.take(i);
                    break;
                }
                Ok(i) => self.take(i),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            let until = Instant::now() + Duration::from_millis(2);
            // A busy first resource must not keep later callbacks waiting forever.
            let count = self.running.len();
            let first = next_database % count.max(1);
            for (name, resource) in self.running.iter().cycle().skip(first).take(count) {
                next_database = (next_database % count) + 1;
                if let Err(error) = resource.db.pump_until(&resource.vm, until) {
                    (self.log)(format!("[{name}] database callback: {error}"));
                }
                if Instant::now() >= until {
                    break;
                }
            }
            for (name, r) in &self.running {
                for e in r.vm.tick() {
                    (self.log)(format!("[{name}] error: {e}"));
                }
            }
            self.do_later();
            self.sample_places();
            self.projection.tick(&self.handle,&self.world);
        }
    }

    fn take(&mut self, i: In) {
        match i {
            In::Joined(p) => {
                let player = player_json(&p, None, self.handle.zone(p.id), self.handle.fluxer(p.id), None);
                self.fire_all("player_joined", &[player]);
            }
            In::Settle(done) => {
                // Stop callbacks can still submit their final saves. Only then
                // seal admission and fence all four workers.
                for resource in self.running.values() {
                    resource.vm.fire("resource_stopping", &[]);
                    resource.db.stop();
                }
                self.db.settle(done);
            }
            In::Left(p) => {
                let player = player_json(&p, None, self.handle.zone(p.id), None, None);
                self.fire_all("player_left", &[player]);
            }
            In::Died { player, killer, weapon } => {
                let p = player_json(&player, None, self.handle.zone(player.id), None, None);
                let mut death = serde_json::json!({"weapon": weapon});
                if let Some(k) = killer {
                    death["killer"] = Json::from(k);
                }
                self.fire_all("player_died", &[p, death]);
            }
            In::Respawned(player) => {
                let p = player_json(&player, None, self.handle.zone(player.id), None, None);
                self.fire_all("player_respawned", &[p]);
            }
            In::Event { from, name, args } => {
                let mut heard = false;
                for (rname, r) in &self.running {
                    if r.vm.listens(&name) {
                        heard = true;
                        for e in r.vm.fire_net(&name, Some(from), &args) {
                            (self.log)(format!("[{rname}] error: {e}"));
                        }
                    }
                }
                if !heard {
                    (self.log)(format!("#{from} sent event `{name}`, which no resource listens for: dropped"));
                }
            }
            In::Command { from, session, queued, line } => {
                if !self.handle.current_command(from, session) { return }
                self.session.set(Some((Some(session), queued)));
                if let Err(e) = self.command(from, &line) {
                    self.handle.notice(from, &e);
                }
                self.session.set(None);
            }
            In::Console(line, queued, reply) => {
                self.session.set(Some((None, queued)));
                let said = self.console(&line);
                self.session.set(None);
                let _ = reply.send(said);
            }
            In::Impact { from, impact, verdict } => {
                let _ = verdict.send(self.impact(from, &impact));
            }
        }
        self.do_later();
    }

    fn do_later(&mut self) {
        // Rounds, as a handler may ask for more (at most a few, against loops).
        for _ in 0..8 {
            let later: Vec<Later> = std::mem::take(&mut *self.later.borrow_mut());
            if later.is_empty() {
                return;
            }
            for l in later {
                match l {
                    Later::Local(name, args) => self.fire_all(&name, &args),
                    Later::Others(from, event, args) => {
                        for (name, r) in self.running.iter().filter(|(n, _)| **n != from) {
                            for e in r.vm.fire(&event, &args) {
                                (self.log)(format!("[{name}] error: {e}"));
                            }
                        }
                    }
                    Later::Execute(line) => {
                        let said = self.console(&line);
                        if !said.is_empty() {
                            self.say(said);
                        }
                    }
                }
            }
        }
    }

    /// Whether every running resource lets `from`'s impact go on.
    fn impact(&self, from: u32, impact: &Impact) -> bool {
        if !self.running.values().any(|r| r.vm.handles("impact")) {
            return true;
        }
        let args = [Json::from(from), serde_json::to_value(impact).unwrap_or(Json::Null)];
        let mut go_on = true;
        for (name, r) in &self.running {
            if !r.vm.handles("impact") {
                continue;
            }
            let (yes, errors) = r.vm.ask("impact", &args);
            for e in errors {
                (self.log)(format!("[{name}] error: {e}"));
            }
            if !yes {
                (self.log)(format!("[{name}] cancelled #{from}'s impact on {}", impact.target));
                go_on = false;
            }
        }
        go_on
    }

    fn fire_all(&self, event: &str, args: &[Json]) {
        for (name, r) in &self.running {
            for e in r.vm.fire(event, args) {
                (self.log)(format!("[{name}] error: {e}"));
            }
        }
    }

    /// Runs command line `line` for `source` (0: the console).
    fn command(&self, source: u32, line: &str) -> Result<(), String> {
        let line = line.trim().trim_start_matches('/');
        let mut words = line.split_whitespace();
        let Some(name) = words.next() else { return Ok(()) };
        let args: Vec<String> = words.map(str::to_owned).collect();
        let name = name.to_lowercase();
        for (rname, r) in &self.running {
            let Some(info) = r.vm.command_info(&name) else { continue };
            if info.restricted && source != 0 && !self.is_admin(source) {
                return Err(format!("/{name}: only an admin may"));
            }
            return match r.vm.command(&name, source, &args, line) {
                Some(Err(e)) => {
                    (self.log)(format!("[{rname}] error in /{name}: {e}"));
                    Err(format!("/{name} failed"))
                }
                _ => Ok(()),
            };
        }
        Err(format!("unknown command /{name}"))
    }

    fn is_admin(&self, id: u32) -> bool {
        // The connection that typed the command, not one that took its place.
        let session = self.session.get().and_then(|(s, _)| s);
        id == 0 || self.handle.who(id, session).is_some_and(|(key, account)| admin_key(&self.admins, &key, account.as_ref()))
    }

    /// A console line: the resources' own commands, else a resource's.
    fn console(&mut self, line: &str) -> String {
        let (word, rest) = line.trim().split_once(' ').map_or((line.trim(), ""), |(w, r)| (w, r.trim()));
        match word {
            "resources" if rest == "--json" => {
                let resources: Vec<_> = self.found().into_iter().map(|(name, _)| {
                    let r = self.running.get(&name);
                    serde_json::json!({
                        "name": name,
                        "running": r.is_some(),
                        "version": r.map_or("", |r| r.manifest.version.as_str()),
                        "kib": r.map(|r| r.vm.memory() / 1024),
                    })
                }).collect();
                serde_json::json!({"sixm_status": 1, "resources": resources}).to_string()
            }
            "resources" => {
                let found = self.found();
                let lines: Vec<String> = found
                    .iter()
                    .map(|(name, auto)| match self.running.get(name) {
                        Some(r) => format!(
                            "  {name} {}: running{}, {} KiB{}, {}",
                            r.manifest.version,
                            if r.has_client { ", sent to players" } else { "" },
                            r.vm.memory() / 1024,
                            if r.manifest.description.is_empty() { String::new() } else { format!(" ({})", r.manifest.description) },
                            r.lease.report()
                        ),
                        None => format!("  {name}: stopped{}", if *auto { "" } else { " (autostart off)" }),
                    })
                    .collect();
                format!("{} resources in {}\n{}", found.len(), self.dir.display(), lines.join("\n"))
            }
            "start" | "ensure" if !rest.is_empty() => {
                if self.running.contains_key(rest) && word == "start" {
                    return format!("{rest} is running (restart {rest} loads it again)");
                }
                self.start(rest)
            }
            "restart" if !rest.is_empty() => self.start(rest),
            "stop" if !rest.is_empty() => self.stop(rest),
            "refresh" => {
                let found = self.found();
                format!("{} resources: {}", found.len(), found.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", "))
            }
            _ => match self.command(0, line) {
                Ok(()) => String::new(),
                Err(e) => e,
            },
        }
    }

    fn stop(&mut self, name: &str) -> String {
        match self.running.remove(name) {
            Some(r) => {
                if name == VOICE_RESOURCE { self.handle.set_voice_policy(None); }
                r.lease.seal();
                r.vm.fire("resource_stopping", &[]);
                r.db.stop();
                if r.has_client {
                    self.handle.stop_resource(name);
                }
                self.refresh_commands();
                format!("{name} stopped")
            }
            None => format!("{name} is not running"),
        }
    }

    /// Loads resource `name` (again, if running).
    fn start(&mut self, name: &str) -> String {
        if !good_name(name) {
            return format!("`{name}` is no resource name (letters, digits, - and _)");
        }
        let dir = self.dir.join(name);
        let loaded = (|| -> Result<Running, String> {
            let (manifest, fx) = match fivem::file(&dir) {
                Some(file) => fivem::load(&dir, file).map(|(m, fx)| (m, Some(fx)))?,
                None => {
                    let text = std::fs::read_to_string(dir.join("resource.toml")).map_err(|e| format!("resource.toml: {e}"))?;
                    (toml::from_str(&text).map_err(|e| format!("resource.toml: {e}"))?, None)
                }
            };
            let voice = manifest.voice_policy(name)?;
            // The client's files, checked before anything runs.
            let bundle = client_bundle(name, &dir, &manifest, fx.as_ref())?;
            // FiveM resources are Luau; otherwise the engine follows the
            // scripts' extensions.
            let engine = if fx.is_some() { Engine::Luau } else { engine_of(&manifest)? };
            let log = self.log.clone();
            let vm = Vm::with_engine(name, engine, Limits::SERVER, move |l| log(l))?;
            let lease = self.world.load(name)?;
            let cars = Cars(self.handle.clone(), Arc::new(()));
            self.api(&vm, cars.1.clone())?;
            // Logical areas are Luau-only for now (they pass script callbacks).
            if fx.is_none() && engine == Engine::Luau { areas::bind(&vm, lease.0.clone(), self.handle.clone())?; }
            let db = self.db.bind(&vm)?;
            store_api(&vm, dir.join("store.json"))?;
            if name == "weapons" {
                vm.put("weapon_list", read(&dir, "weapons.txt")?)?;
            }
            if let Some(fx) = &fx {
                let (later, me) = (self.later.clone(), name.to_owned());
                vm.function("__fivem", "others", move |lua, (event, args): (String, Variadic<Value>)| {
                    later.borrow_mut().push(Later::Others(me.clone(), event, to_json(lua, args)?));
                    Ok(())
                })?;
                fivem::files_api(&vm, &dir)?;
                vm.fivem_kvp(dir.join("kvp.json"))?;
                vm.enable_fivem(&fx.said.info("server"))?;
                vm.load("mysql", include_str!("mysql.luau"))?;
                let mut sources = Vec::new();
                for path in &manifest.server_scripts {
                    let source = read(&dir, path)?;
                    vm.load_fivem(path, &source).map_err(|e| format!("{path}: {e}"))?;
                    sources.push(source);
                }
                for note in &fx.notes {
                    self.say(format!("[{name}] {note}"));
                }
                let missing = vm.fivem_missing(sources.iter().map(String::as_str));
                if !missing.is_empty() {
                    self.say(format!("[{name}] its server scripts use what sixm doesn't have: {}", missing.join(", ")));
                }
            } else {
                for path in &manifest.server_scripts {
                    vm.load(path, &read(&dir, path)?).map_err(|e| format!("{path}: {e}"))?;
                }
            }
            let has_client = manifest.ui_page.is_some() || !manifest.client_scripts.is_empty();
            if name == VOICE_RESOURCE { self.handle.set_voice_policy(voice); }
            if has_client {
                self.handle.start_resource(bundle);
            }
            Ok(Running {
                db,
                lease,
                vm,
                manifest,
                has_client,
                _cars: cars,
            })
        })();
        match loaded {
            Ok(r) => {
                let again = self.running.contains_key(name);
                let had_client = self.running.get(name).is_some_and(|o| o.has_client);
                if let Some(old) = self.running.remove(name) {
                    old.lease.seal();
                    old.vm.fire("resource_stopping", &[]);
                    old.db.stop();
                }
                if had_client && !r.has_client {
                    self.handle.stop_resource(name);
                }
                let what = format!(
                    "{name} {}{}: {} server, {} client scripts",
                    r.manifest.version,
                    if again { " restarted" } else { " started" },
                    r.manifest.server_scripts.len(),
                    r.manifest.client_scripts.len()
                );
                r.db.activate();
                self.running.insert(name.to_owned(), r);
                self.refresh_commands();
                let r = &self.running[name];
                // Players already in, for a resource that greets them.
                for e in r.vm.fire("resource_started", &[Json::from(name)]) {
                    (self.log)(format!("[{name}] error: {e}"));
                }
                what
            }
            Err(e) => format!("{name} not started: {e}"),
        }
    }

    fn refresh_commands(&self) {
        let mut all = Vec::new();
        for (rname, r) in &self.running {
            for c in r.vm.commands() {
                all.push((c, rname.clone()));
            }
        }
        *self.commands.borrow_mut() = all;
    }

    /// The server's functions for a resource's scripts.
    fn api(&self, vm: &Vm, instance: Arc<()>) -> Result<(), String> {
        if vm.name() == VOICE_RESOURCE {
            let h = self.handle.clone();
            vm.host("voice", "set_mode", move |(id, mode): (u32, u8)| {
                Ok(h.set_voice_mode(id, mode))
            })?;
            let h = self.handle.clone();
            vm.host("voice", "join", move |(id, channel): (u32, u32)| Ok(h.join_voice_channel(id, channel)))?;
            let h = self.handle.clone();
            vm.host("voice", "leave", move |(id, channel): (u32, u32)| Ok(h.leave_voice_channel(id, channel)))?;
        }
        let h = self.handle.clone();
        vm.host("net", "emit", move |(target, name, rest): (i64, String, Rest)| {
            let to = if target < 0 { Target::All } else { Target::Player(target as u32) };
            h.emit(to, &name, rest.0);
            Ok(())
        })?;
        let h = self.handle.clone();
        vm.host("", "players", move |()| {
            let list: Vec<Json> = h.players().iter().map(|p| player_json(p, h.player(p.id).and_then(|(_, pos)| pos), h.zone(p.id), h.fluxer(p.id), h.seat(p.id))).collect();
            Ok(Json::Array(list))
        })?;
        if vm.name() == "moderation" {
            let (h, admins, session) = (self.handle.clone(), self.admins.clone(), self.session.clone());
            let moves = std::rc::Rc::new(std::cell::RefCell::new(larp_net::server::Moves::default()));
            let (step, step_handle, step_admins) = (moves.clone(), h.clone(), admins.clone());
            vm.host("", "step_move_group", move |enabled: bool| {
                let roles = step_admins.read().unwrap_or_else(|e| e.into_inner());
                Ok(step.borrow_mut().step_group(&step_handle, &roles, enabled))
            })?;
            vm.host("", "moderate", move |(src, action, id, reason, selected): (u32, String, u32, String, Option<String>)| {
                let roles = admins.read().unwrap_or_else(|e| e.into_inner());
                let Some(context) = session.get() else { return Ok("Run this command directly.".to_owned()) };
                if (src == 0) != context.0.is_none() { return Ok("Admin access required.".to_owned()) }
                if action == "tp_group" {
                    return Ok(moves.borrow_mut().start_group(&h, &roles, context, src, id));
                }
                if matches!(action.as_str(), "goto" | "bring" | "acceptbring" | "tp") {
                    return Ok(moves.borrow_mut().run(&h, &roles, context, src, &action, id, &reason));
                }
                Ok(h.moderate(src, context, &roles, &action, id, &reason, selected.as_deref()))
            })?;
        }
        let h = self.handle.clone();
        vm.host("", "player", move |id: u32| match h.player(id) {
            Some((p, pos)) => Ok(player_json(&p, pos, h.zone(id), h.fluxer(id), h.seat(id))),
            None => Ok(Json::Null),
        })?;
        let h = self.handle.clone();
        vm.host("", "notice", move |(id, text): (u32, String)| {
            h.notice(id, &text);
            Ok(())
        })?;
        let h = self.handle.clone();
        vm.host("", "kick", move |(id, reason): (u32, Option<String>)| Ok(h.kick(id, reason.as_deref().unwrap_or("kicked"))))?;
        let h = self.handle.clone();
        // The model is a string: a Lua number can't hold 64 bits.
        let fleet = instance.clone();
        vm.host("", "spawn_car", move |(id, model, options): (u32, String, Json)| {
            let (mut handoff, mut place) = (false, None);
            if let Json::Object(t) = &options {
                handoff = t.get("handoff") == Some(&Json::Bool(true));
                // `at = {x, y, z}` and `heading` (degrees): a held car there.
                if let Some(Json::Array(at)) = t.get("at") {
                    let n = |i: usize| at.get(i).and_then(Json::as_f64).unwrap_or(0.0) as f32;
                    let pos: [f32; 3] = [n(0), n(1), n(2)];
                    let heading = t.get("heading").and_then(Json::as_f64).unwrap_or(0.0) as f32;
                    place = Some((pos, heading));
                }
            }
            Ok(u64::from_str_radix(&model, 16).ok().and_then(|model| {
                if handoff { h.spawn_held_car_at(&fleet, id, model, place) } else { h.spawn_car(id, model, 5.0) }
            }))
        })?;
        let h = self.handle.clone();
        vm.host("", "remove_held_car", move |id: u32| {
            Ok(h.remove_held_car(&instance, id))
        })?;
        let h = self.handle.clone();
        vm.host("", "remove_object", move |object: u32| Ok(h.remove_object(object)))?;
        let h = self.handle.clone();
        vm.host("", "set_zone", move |(id, zone): (u32, u32)| Ok(h.set_zone(id, zone)))?;
        let (h, admins) = (self.handle.clone(), self.admins.clone());
        vm.host("", "is_admin", move |id: u32| Ok(id == 0 || h.who(id, None).is_some_and(|(key, account)| admin_key(&admins, &key, account.as_ref()))))?;
        let h = self.handle.clone();
        vm.host("world", "get", move |()| {
            let w = h.world();
            let weather = crate::weather::name_of(w.weather).map_or_else(|| format!("0x{:08x}", w.weather), str::to_owned);
            Ok(serde_json::json!({
                "hour": w.hour, "minute": w.minute, "minute_ms": w.ms_per_minute,
                "weather": weather, "cycle": crate::weather::cycling(),
                "traffic": w.traffic.map_or(1.0, |v| v.value()),
                "people": w.people.map_or(1.0, |v| v.value()),
            }))
        })?;
        // The setters answer true, or false and why.
        let h = self.handle.clone();
        vm.host("world", "set_traffic", move |value: f64| Ok(set_density(&h, value, |w, v| w.traffic = Some(v))))?;
        let h = self.handle.clone();
        vm.host("world", "set_people", move |value: f64| Ok(set_density(&h, value, |w, v| w.people = Some(v))))?;
        let h = self.handle.clone();
        vm.host("world", "set_time", move |time: String| {
            // Tried on a copy first: a refused time is not sent to everyone.
            if let Err(e) = crate::set_time(&mut h.world(), &time) {
                return Ok((false, Some(e)));
            }
            h.set_world(|w| { let _ = crate::set_time(w, &time); });
            Ok((true, None))
        })?;
        let h = self.handle.clone();
        vm.host("world", "set_minute_ms", move |ms: f64| {
            let ok = ms == 0.0 || (ms.fract() == 0.0 && (100.0..=3_600_000.0).contains(&ms));
            if ok {
                h.set_world(|w| w.ms_per_minute = ms as u32);
            }
            Ok((ok, (!ok).then_some("give 0 to stop the clock, or a whole number from 100 to 3600000")))
        })?;
        let h = self.handle.clone();
        vm.host("world", "set_weather", move |(name, instant): (String, Option<bool>)| {
            Ok(match crate::weather::choose(&h, &name, instant.unwrap_or(false)) {
                Ok(queued) => (true, queued.then(|| "queued".to_owned())),
                Err(e) => (false, Some(e)),
            })
        })?;
        let commands = self.commands.clone();
        vm.host("", "commands", move |()| {
            let list: Vec<Json> = commands
                .borrow()
                .iter()
                .map(|(c, resource)| {
                    serde_json::json!({"name": c.name, "help": c.help, "restricted": c.restricted, "resource": resource,
                        "usage": c.usage, "details": c.details, "complete": c.complete})
                })
                .collect();
            Ok(Json::Array(list))
        })?;
        let later = self.later.clone();
        vm.host("", "execute", move |line: String| {
            later.borrow_mut().push(Later::Execute(line));
            Ok(())
        })?;
        let later = self.later.clone();
        vm.host("", "emit", move |(name, rest): (String, Rest)| {
            later.borrow_mut().push(Later::Local(name, rest.0));
            Ok(())
        })?;
        let later = self.later.clone();
        vm.host("", "give_weapon", move |(id, name): (u32, String)| {
            if id != 0 && !name.is_empty() && name.len() <= 40 {
                later.borrow_mut().push(Later::Local("weapons:script".into(), vec![Json::from(id), Json::from(name)]));
            }
            Ok(())
        })?;
        vm.put("SERVER", true)?;
        Ok(())
    }
}

/// `world.set_traffic` and `world.set_people`: true, or false and why.
fn set_density(
    handle: &Handle,
    value: f64,
    set: fn(&mut larp_net::World, larp_net::proto::Density),
) -> (bool, Option<&'static str>) {
    let Ok(value) = larp_net::proto::Density::try_from(value) else {
        return (false, Some("give a number from 0 to 1"));
    };
    handle.set_world(|w| set(w, value));
    (true, None)
}

/// What a resource keeps between runs: `store.get(key)` and
/// `store.set(key, value)` (nil removes), in `store.json` in its folder.
fn store_api(vm: &Vm, file: std::path::PathBuf) -> Result<(), String> {
    const MOST: usize = 4 * 1024 * 1024;
    let all: serde_json::Map<String, Json> = match crate::store::read(&file) {
        // A file that can't be read is not written over.
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| format!("store.json: {e}"))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
        Err(e) => return Err(format!("store.json: {e}")),
    };
    let all = std::rc::Rc::new(std::cell::RefCell::new(all));
    let read = all.clone();
    vm.host("store", "get", move |key: String| match read.borrow().get(&key) {
        Some(v) => Ok(v.clone()),
        None => Ok(Json::Null),
    })?;
    vm.host("store", "set", move |(key, rest): (String, Rest)| {
        let value = rest.0.into_iter().next().unwrap_or(Json::Null);
        let mut all = all.borrow_mut();
        if value.is_null() {
            all.remove(&key);
        } else {
            all.insert(key, value);
        }
        let text = serde_json::to_vec(&*all).map_err(|e| e.to_string())?;
        if text.len() > MOST {
            return Err("the store is full".into());
        }
        crate::store::write(&file, text).map_err(|e| format!("store.json: {e}"))
    })?;
    Ok(())
}

/// A player as scripts see them. `car`, when known: the shared car they are
/// in and whether they drive it, or false for none.
fn player_json(p: &PlayerInfo, pos: Option<[f32; 3]>, zone: Option<u32>, fluxer: Option<larp_net::fluxer::Account>, car: Option<Option<(u32, bool)>>) -> Json {
    let mut j = serde_json::json!({"id": p.id, "name": p.name, "key": p.key, "zone": zone.unwrap_or(0)});
    // Signed in with Fluxer: who on Fluxer (ids are text: too long for a number).
    if let Some(a) = fluxer {
        j["fluxer"] = serde_json::json!({"id": a.id, "username": a.username, "name": a.shown()});
    }
    if let Some([x, y, z]) = pos {
        j["pos"] = serde_json::json!({"x": x, "y": y, "z": z});
    }
    match car {
        Some(Some((object, driver))) => j["car"] = serde_json::json!({"object": object, "driver": driver}),
        Some(None) => j["car"] = Json::Bool(false),
        None => {}
    }
    j
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) fn database_fixture(dir: &Path) -> Result<Vec<String>, String> {
    let (manifest, fx) = fivem::load(dir, "fxmanifest.lua")?;
    assert!(fx.notes.is_empty(), "{:?}", fx.notes);
    Ok(manifest.server_scripts)
}
