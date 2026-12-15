//! sixm's resource scripts: the code a server runs, and sends its players
//! to run, to make its game (chat, rules, modes). FiveM's resources, in
//! sixm's own way.
//!
//! A resource's scripts run in a [`Vm`] of their own: Luau (Roblox's Lua,
//! made to run code no one vetted), sandboxed:
//! - no files, no network, no processes: Luau has no `io` and no `os` but
//!   the clock; mlua's `require` (which reads files), `loadstring`,
//!   `getfenv`/`setfenv`, `collectgarbage` and the `debug` library are
//!   taken out;
//! - scripts are read as source text ([`text`]);
//! - the built-in libraries are read-only (`luaL_sandbox`); a resource's
//!   globals are its own table;
//! - a memory limit ([`Limits::memory`]) and a time limit on every call
//!   into the scripts ([`Limits::per_call`]): a loop that never ends is
//!   stopped with an error instead of freezing the game or the server.
//!
//! What every resource has, on both sides (the server and the game add
//! their own, see `docs` in `resources/README.md`):
//! - `print(...)`, `now()` (seconds since the resource started),
//!   `resource` (its name);
//! - `on(name, fn)`: a local event (`player_joined`, `tick`, ...);
//!   `emit(name, ...)` fires one in this resource;
//! - `net.on(name, fn)`: an event from the other side (on the server the
//!   handler gets the sending player's id first); only events a resource
//!   listens for are taken, as FiveM's `RegisterNetEvent` asks;
//! - `register_command(name, fn, {help = "...", restricted = false})`:
//!   `/name` typed in chat or a console runs `fn(source, args, raw)`;
//! - `set_timeout(ms, fn)`, `set_interval(ms, fn)`, `clear_timer(id)`;
//! - `json.encode(v)`, `json.decode(s)`.
//!
//! Values cross between scripts, sides and the host as JSON
//! ([`serde_json::Value`]); JSON's null is Lua's nil.

mod abi;
pub mod fivem;
mod js;
pub mod nui;

pub use abi::{Args, Callback, FromScript, IntoScript, Rest, SVal};

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use mlua::{Function, Lua, LuaOptions, LuaSerdeExt, MultiValue, StdLib, Table, Value, Variadic, VmState};
pub use serde_json::Value as Json;

/// How much a resource may take.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Bytes of memory its scripts may hold.
    pub memory: usize,
    /// How long one call into its scripts (loading a file, an event, a
    /// timer, a command) may run.
    pub per_call: Duration,
}

impl Limits {
    /// For a player's game: a resource must not slow the frame.
    pub const CLIENT: Limits = Limits { memory: 64 << 20, per_call: Duration::from_millis(100) };
    /// For the server.
    pub const SERVER: Limits = Limits { memory: 256 << 20, per_call: Duration::from_millis(500) };
}

/// A command a resource registered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandInfo {
    pub name: String,
    pub help: String,
    /// Only the server's console and its admins may run it (on the server).
    pub restricted: bool,
    /// How it is typed, as `/tp [name or #id]`, for `/help <command>`.
    pub usage: String,
    /// What each of its values means, a line each, for `/help <command>`.
    pub details: Vec<String>,
    /// The words Tab offers for each of its values in turn (the first
    /// list for the first value), as weather names for `/weather`.
    pub complete: Vec<Vec<String>>,
}

/// The longest `usage` and detail line kept, and the most detail lines.
pub(crate) const USAGE_MAX: usize = 120;
pub(crate) const DETAIL_MAX: usize = 160;
pub(crate) const DETAILS_MAX: usize = 12;
/// The most values `complete` lists words for, words for each, and letters
/// in a word.
pub(crate) const COMPLETE_ARGS: usize = 8;
pub(crate) const COMPLETE_WORDS: usize = 128;
pub(crate) const WORD_MAX: usize = 32;

/// `complete`'s words: a list of lists, one for each value, or one list of
/// words for the first. A word is one word, kept as it is; anything else
/// is left out.
fn complete_words(list: &Table) -> Vec<Vec<String>> {
    let word = |v: &mlua::Value| match v {
        mlua::Value::String(s) => s.to_str().ok().map(|s| s.to_string()).filter(|w| {
            !w.is_empty() && w.chars().count() <= WORD_MAX && !w.contains(char::is_whitespace)
        }),
        _ => None,
    };
    let words = |t: &Table| -> Vec<String> {
        t.clone()
            .sequence_values::<mlua::Value>()
            .flatten()
            .filter_map(|v| word(&v))
            .take(COMPLETE_WORDS)
            .collect()
    };
    let first: Vec<mlua::Value> = list
        .clone()
        .sequence_values::<mlua::Value>()
        .flatten()
        .collect();
    if matches!(first.first(), Some(mlua::Value::String(_))) {
        return vec![words(list)];
    }
    first
        .iter()
        .take(COMPLETE_ARGS)
        .map(|v| {
            if let mlua::Value::Table(t) = v {
                words(t)
            } else {
                Vec::new()
            }
        })
        .collect()
}

/// [`complete_words`] as the table a script reads back.
fn complete_table(lua: &Lua, lists: &[Vec<String>]) -> mlua::Result<Table> {
    let out = lua.create_table()?;
    for words in lists {
        out.raw_push(lua.create_sequence_from(words.iter().cloned())?)?;
    }
    Ok(out)
}

/// `s` cut to at most `max` characters.
pub(crate) fn clip(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// `source` as a chunk of source text. Every script is loaded through here.
pub(crate) fn text<'a>(lua: &Lua, source: &'a str) -> mlua::chunk::Chunk<'a> {
    lua.load(source).set_mode(mlua::chunk::ChunkMode::Text)
}

/// Which script engine a resource runs in. Chosen per resource; a resource
/// is all one engine (see the host's loader).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    /// Luau (Roblox's Lua), via mlua. The original engine; FiveM
    /// compatibility and the bundled resources run here.
    Luau,
    /// JavaScript, via V8 (deno_core).
    Js,
}

/// The engine behind a [`Vm`].
enum Backend {
    Luau(LuauVm),
    Js(js::JsVm),
}

/// One resource's scripts, in the engine chosen for that resource. The host
/// (the server and the game's mod) drives every resource through this type,
/// whatever engine runs inside. Construct with [`Vm::new`] (Luau) or
/// [`Vm::with_engine`].
pub struct Vm {
    inner: Backend,
}

impl Vm {
    /// A new, empty Luau resource `name`; `log` gets its `print`s. Shorthand
    /// for [`Vm::with_engine`] with [`Engine::Luau`].
    pub fn new(name: &str, limits: Limits, log: impl Fn(String) + 'static) -> Result<Vm, String> {
        Self::with_engine(name, Engine::Luau, limits, log)
    }

    /// A new, empty resource `name` running in `engine`; `log` gets its
    /// `print`s.
    pub fn with_engine(name: &str, engine: Engine, limits: Limits, log: impl Fn(String) + 'static) -> Result<Vm, String> {
        let inner = match engine {
            Engine::Luau => Backend::Luau(LuauVm::new(name, limits, log)?),
            Engine::Js => Backend::Js(js::JsVm::new(name, limits, log)?),
        };
        Ok(Vm { inner })
    }

    /// Which engine runs this resource.
    pub fn engine(&self) -> Engine {
        match &self.inner {
            Backend::Luau(_) => Engine::Luau,
            Backend::Js(_) => Engine::Js,
        }
    }

    /// The Luau backend, for Luau-only paths (FiveM, the database template
    /// renderer). Panics on a non-Luau resource; callers reach it only from
    /// code that a Luau resource runs.
    pub(crate) fn luau(&self) -> &LuauVm {
        match &self.inner {
            Backend::Luau(v) => v,
            Backend::Js(_) => panic!("a Luau-only path was used on a JS resource"),
        }
    }

    pub fn name(&self) -> &str {
        match &self.inner {
            Backend::Luau(v) => v.name(),
            Backend::Js(v) => v.name(),
        }
    }

    /// The raw Luau state. Luau-only; see [`Vm::luau`].
    pub fn lua(&self) -> &Lua {
        self.luau().lua()
    }

    pub fn api(&self, name: &str) -> Table {
        self.luau().api(name)
    }

    pub fn set(&self, name: &str, value: impl mlua::IntoLua) -> Result<(), String> {
        self.luau().set(name, value)
    }

    pub fn function<A, R, F>(&self, table: &str, name: &str, f: F) -> Result<(), String>
    where
        A: mlua::FromLuaMulti,
        R: mlua::IntoLuaMulti,
        F: Fn(&Lua, A) -> mlua::Result<R> + 'static,
    {
        self.luau().function(table, name, f)
    }

    /// Adds an engine-agnostic host function (see [`crate::abi`]). Prefer this
    /// to [`Vm::function`]: it runs under any engine.
    pub fn host<A, R, F>(&self, table: &str, name: &str, f: F) -> Result<(), String>
    where
        A: FromScript,
        R: IntoScript,
        F: Fn(A) -> Result<R, String> + 'static,
    {
        match &self.inner {
            Backend::Luau(v) => v.host(table, name, f),
            Backend::Js(v) => v.host(table, name, f),
        }
    }

    /// Sets a resource global to a data value, under any engine.
    pub fn put(&self, name: &str, value: impl Into<Json>) -> Result<(), String> {
        let value = value.into();
        match &self.inner {
            Backend::Luau(v) => v.set(name, to_lua(&v.lua, &value).map_err(err)?),
            Backend::Js(v) => v.put(name, value),
        }
    }

    pub fn database_budget(&self) -> Result<(), String> {
        match &self.inner {
            Backend::Luau(v) => v.database_budget(),
            // No database under JS yet; nothing to install.
            Backend::Js(_) => Ok(()),
        }
    }

    pub fn guarded<R>(&self, f: impl FnOnce() -> mlua::Result<R>) -> Result<R, String> {
        self.luau().guarded(f)
    }

    pub fn enable_nui_callbacks(&self) -> Result<(), String> {
        match &self.inner {
            Backend::Luau(v) => v.enable_nui_callbacks(),
            // NUI callbacks under JS are not wired yet.
            Backend::Js(_) => Ok(()),
        }
    }

    pub fn dispatch_nui(&self, name: &str, data: &Json, reply: impl Fn(Result<Json, String>) + 'static) -> Result<(), String> {
        match &self.inner {
            Backend::Luau(v) => v.dispatch_nui(name, data, reply),
            Backend::Js(_) => Err("NUI callbacks are not supported under the JS engine yet".into()),
        }
    }

    pub fn load(&self, chunk: &str, source: &str) -> Result<(), String> {
        match &self.inner {
            Backend::Luau(v) => v.load(chunk, source),
            Backend::Js(v) => v.load(chunk, source),
        }
    }

    pub fn eval(&self, source: &str) -> Result<Json, String> {
        match &self.inner {
            Backend::Luau(v) => v.eval(source),
            Backend::Js(v) => v.eval(source),
        }
    }

    pub fn dispatch_place(&self, kind: &str, args: &[Json]) -> Result<(), String> {
        match &self.inner {
            Backend::Luau(v) => v.dispatch_place(kind, args),
            // Logical places are not wired under JS yet.
            Backend::Js(_) => Ok(()),
        }
    }

    pub fn fire(&self, event: &str, args: &[Json]) -> Vec<String> {
        match &self.inner {
            Backend::Luau(v) => v.fire(event, args),
            Backend::Js(v) => v.fire(event, args),
        }
    }

    pub fn fire_with_rollback<F: FnOnce()>(&self, event: &str, args: &[Json], checkpoint: impl FnMut() -> F) -> Vec<String> {
        match &self.inner {
            Backend::Luau(v) => v.fire_with_rollback(event, args, checkpoint),
            Backend::Js(v) => v.fire_with_rollback(event, args, checkpoint),
        }
    }

    pub fn ask(&self, event: &str, args: &[Json]) -> (bool, Vec<String>) {
        match &self.inner {
            Backend::Luau(v) => v.ask(event, args),
            Backend::Js(v) => v.ask(event, args),
        }
    }

    pub fn handles(&self, event: &str) -> bool {
        match &self.inner {
            Backend::Luau(v) => v.handles(event),
            Backend::Js(v) => v.handles(event),
        }
    }

    pub fn listens(&self, event: &str) -> bool {
        match &self.inner {
            Backend::Luau(v) => v.listens(event),
            Backend::Js(v) => v.listens(event),
        }
    }

    pub fn fire_net(&self, event: &str, source: Option<u32>, args: &[Json]) -> Vec<String> {
        match &self.inner {
            Backend::Luau(v) => v.fire_net(event, source, args),
            Backend::Js(v) => v.fire_net(event, source, args),
        }
    }

    pub fn commands(&self) -> Vec<CommandInfo> {
        match &self.inner {
            Backend::Luau(v) => v.commands(),
            Backend::Js(v) => v.commands(),
        }
    }

    pub fn command_info(&self, name: &str) -> Option<CommandInfo> {
        match &self.inner {
            Backend::Luau(v) => v.command_info(name),
            Backend::Js(v) => v.command_info(name),
        }
    }

    pub fn command(&self, name: &str, source: u32, args: &[String], raw: &str) -> Option<Result<(), String>> {
        match &self.inner {
            Backend::Luau(v) => v.command(name, source, args, raw),
            Backend::Js(v) => v.command(name, source, args, raw),
        }
    }

    pub fn tick(&self) -> Vec<String> {
        match &self.inner {
            Backend::Luau(v) => v.tick(),
            Backend::Js(v) => v.tick(),
        }
    }

    pub fn take_errors(&self) -> Vec<String> {
        match &self.inner {
            Backend::Luau(v) => v.take_errors(),
            Backend::Js(v) => v.take_errors(),
        }
    }

    pub fn memory(&self) -> usize {
        match &self.inner {
            Backend::Luau(v) => v.memory(),
            Backend::Js(v) => v.memory(),
        }
    }
}

/// One resource's scripts, in a single sandboxed Luau VM. Wrapped by [`Vm`].
pub(crate) struct LuauVm {
    name: String,
    lua: Lua,
    env: Table,
    /// Its local events' handlers: name -> list of functions.
    handlers: Table,
    /// Its net events' handlers.
    net_handlers: Table,
    /// Its commands: name -> { fn, help, restricted }.
    commands: Table,
    /// Its timers: id -> { at, every, fn } (at: seconds on its clock).
    timers: Table,
    next_timer: Rc<Cell<i64>>,
    deadline: Rc<Cell<Option<Instant>>>,
    strict_nui_deadline: Rc<Cell<bool>>,
    limits: Limits,
    start: Instant,
    log: Rc<dyn Fn(String)>,
    /// Errors from calls the host did not wait on (timers, `emit` inside
    /// scripts), until [`Vm::take_errors`].
    errors: Rc<RefCell<Vec<String>>>,
}

/// Globals mlua or Luau give that a sandboxed script must not have.
const TAKEN_OUT: &[&str] = &["require", "loadstring", "getfenv", "setfenv", "collectgarbage", "gcinfo", "debug", "load", "dofile", "loadfile"];

fn err(e: mlua::Error) -> String {
    // A Lua error's message, without the Rust side's wrapping.
    match e {
        mlua::Error::CallbackError { traceback, cause } => format!("{}\n{traceback}", err((*cause).clone())),
        mlua::Error::RuntimeError(s) | mlua::Error::SyntaxError { message: s, .. } => s,
        mlua::Error::MemoryError(s) => format!("out of memory ({s})"),
        other => other.to_string(),
    }
}

impl LuauVm {
    /// A new, empty resource `name`; `log` gets its `print`s.
    pub fn new(name: &str, limits: Limits, log: impl Fn(String) + 'static) -> Result<LuauVm, String> {
        let libs = StdLib::COROUTINE | StdLib::TABLE | StdLib::OS | StdLib::STRING | StdLib::UTF8 | StdLib::BIT | StdLib::MATH | StdLib::BUFFER;
        let lua = Lua::new_with(libs, LuaOptions::new()).map_err(err)?;
        let g = lua.globals();
        for name in TAKEN_OUT {
            g.raw_remove(*name).map_err(err)?;
        }
        lua.sandbox(true).map_err(err)?;
        lua.set_memory_limit(limits.memory).map_err(err)?;

        let deadline: Rc<Cell<Option<Instant>>> = Rc::new(Cell::new(None));
        let d = deadline.clone();
        let strict_nui_deadline=Rc::new(Cell::new(false));
        let strict=strict_nui_deadline.clone();
        let per_call = limits.per_call;
        lua.set_interrupt(move |_| {
            if d.get().is_some_and(|at| Instant::now() > at) {
                if strict.get() { return Err(mlua::Error::runtime("NUI callback exceeded its time budget")); }
                // The limit stays passed until the call ends: a script that
                // catches this error gets no time of its own.
                return Err(mlua::Error::runtime(format!("took longer than {} ms: stopped", per_call.as_millis())));
            }
            Ok(VmState::Continue)
        });

        // The resource's own globals, falling back to the (read-only) built-ins.
        let env = lua.create_table().map_err(err)?;
        let meta = lua.create_table().map_err(err)?;
        meta.raw_set("__index", lua.globals()).map_err(err)?;
        env.set_metatable(Some(meta)).map_err(err)?;

        let log: Rc<dyn Fn(String)> = Rc::new(log);
        let vm = LuauVm {
            name: name.to_owned(),
            handlers: lua.create_table().map_err(err)?,
            net_handlers: lua.create_table().map_err(err)?,
            commands: lua.create_table().map_err(err)?,
            timers: lua.create_table().map_err(err)?,
            next_timer: Rc::new(Cell::new(1)),
            deadline,
            strict_nui_deadline,
            limits,
            start: Instant::now(),
            log,
            errors: Rc::new(RefCell::new(Vec::new())),
            env,
            lua,
        };
        vm.builtins().map_err(err)?;
        Ok(vm)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn lua(&self) -> &Lua {
        &self.lua
    }

    /// The resource's global `name`, a table made if missing: where a host
    /// puts its functions (`net`, `ui`, `input`, ...).
    pub fn api(&self, name: &str) -> Table {
        if let Ok(Value::Table(t)) = self.env.raw_get::<Value>(name) {
            return t;
        }
        let t = self.lua.create_table().expect("a table");
        let _ = self.env.raw_set(name, t.clone());
        t
    }

    /// Sets the resource's global `name`.
    pub fn set(&self, name: &str, value: impl mlua::IntoLua) -> Result<(), String> {
        self.env.raw_set(name, value).map_err(err)
    }

    /// Adds a host function as the resource's global `table.name` (or
    /// `name` if `table` is empty).
    pub fn function<A, R, F>(&self, table: &str, name: &str, f: F) -> Result<(), String>
    where
        A: mlua::FromLuaMulti,
        R: mlua::IntoLuaMulti,
        F: Fn(&Lua, A) -> mlua::Result<R> + 'static,
    {
        let f = self.lua.create_function(f).map_err(err)?;
        if table.is_empty() { self.env.raw_set(name, f) } else { self.api(table).raw_set(name, f) }.map_err(err)
    }

    /// Adds an engine-agnostic host function as the resource's global
    /// `table.name` (or `name` if `table` is empty). The same closure runs
    /// under any engine; see [`crate::abi`].
    pub fn host<A, R, F>(&self, table: &str, name: &str, f: F) -> Result<(), String>
    where
        A: FromScript,
        R: IntoScript,
        F: Fn(A) -> Result<R, String> + 'static,
    {
        let func = self
            .lua
            .create_function(move |lua, margs: MultiValue| {
                let svals = margs
                    .into_iter()
                    .map(|v| mlua_to_sval(lua, v))
                    .collect::<mlua::Result<Vec<SVal>>>()?;
                let mut args = Args::new(&svals);
                let a = A::from_script(&mut args).map_err(mlua::Error::runtime)?;
                let outs = f(a)
                    .map_err(mlua::Error::runtime)?
                    .into_script()
                    .map_err(mlua::Error::runtime)?;
                let mut mv = MultiValue::new();
                for s in outs {
                    mv.push_back(sval_to_mlua(lua, s)?);
                }
                Ok(mv)
            })
            .map_err(err)?;
        if table.is_empty() { self.env.raw_set(name, func) } else { self.api(table).raw_set(name, func) }.map_err(err)
    }

    fn now(start: Instant) -> f64 {
        start.elapsed().as_secs_f64()
    }

    fn builtins(&self) -> mlua::Result<()> {
        let lua = &self.lua;
        self.env.raw_set("resource", self.name.clone())?;
        let (log, name) = (self.log.clone(), self.name.clone());
        self.env.raw_set(
            "print",
            lua.create_function(move |_, args: Variadic<Value>| {
                let parts: Vec<String> = args.iter().map(|v| v.to_string().unwrap_or_else(|_| format!("{v:?}"))).collect();
                log(format!("[{name}] {}", parts.join(" ")));
                Ok(())
            })?,
        )?;
        let start = self.start;
        self.env.raw_set("now", lua.create_function(move |_, ()| Ok(Self::now(start)))?)?;

        let handlers = self.handlers.clone();
        self.env.raw_set("on", lua.create_function(move |lua, (event, f): (String, Function)| add_handler(lua, &handlers, &event, f))?)?;
        let net = lua.create_table()?;
        let net_handlers = self.net_handlers.clone();
        net.raw_set("on", lua.create_function(move |lua, (event, f): (String, Function)| add_handler(lua, &net_handlers, &event, f))?)?;
        self.env.raw_set("net", net)?;
        let (handlers, errors) = (self.handlers.clone(), self.errors.clone());
        self.env.raw_set(
            "emit",
            lua.create_function(move |_, (event, args): (String, MultiValue)| {
                for e in call_all(&handlers, &event, &args) {
                    errors.borrow_mut().push(e);
                }
                Ok(())
            })?,
        )?;

        let commands = self.commands.clone();
        self.env.raw_set(
            "register_command",
            lua.create_function(move |lua, (name, f, opts): (String, Function, Option<Table>)| {
                let name = name.trim_start_matches('/').to_lowercase();
                if name.is_empty() || name.contains(char::is_whitespace) {
                    return Err(mlua::Error::runtime("a command's name is one word"));
                }
                let c = lua.create_table()?;
                c.raw_set("fn", f)?;
                c.raw_set("help", opts.as_ref().and_then(|o| o.raw_get::<Option<String>>("help").ok().flatten()).unwrap_or_default())?;
                c.raw_set("restricted", opts.as_ref().and_then(|o| o.raw_get::<Option<bool>>("restricted").ok().flatten()).unwrap_or(false))?;
                // Help text only: a wrong type is left out, not an error.
                let usage = opts.as_ref().and_then(|o| o.raw_get::<Option<String>>("usage").ok().flatten()).unwrap_or_default();
                c.raw_set("usage", clip(&usage, USAGE_MAX))?;
                let details = lua.create_table()?;
                if let Some(list) = opts.as_ref().and_then(|o| o.raw_get::<Option<Table>>("details").ok().flatten()) {
                    for line in list.sequence_values::<String>().flatten().take(DETAILS_MAX) {
                        details.raw_push(clip(&line, DETAIL_MAX))?;
                    }
                }
                c.raw_set("details", details)?;
                let complete = opts.as_ref().and_then(|o| o.raw_get::<Option<Table>>("complete").ok().flatten());
                c.raw_set("complete", complete_table(lua, &complete.as_ref().map(complete_words).unwrap_or_default())?)?;
                commands.raw_set(name, c)
            })?,
        )?;

        for (name, repeat) in [("set_timeout", false), ("set_interval", true)] {
            let (timers, next) = (self.timers.clone(), self.next_timer.clone());
            self.env.raw_set(
                name,
                lua.create_function(move |lua, (ms, f): (f64, Function)| {
                    let id = next.get();
                    next.set(id + 1);
                    let secs = (ms / 1000.0).max(0.0);
                    let t = lua.create_table()?;
                    t.raw_set("at", Self::now(start) + secs)?;
                    t.raw_set("every", if repeat { secs.max(0.001) } else { 0.0 })?;
                    t.raw_set("fn", f)?;
                    timers.raw_set(id, t)?;
                    Ok(id)
                })?,
            )?;
        }
        let timers = self.timers.clone();
        self.env.raw_set("clear_timer", lua.create_function(move |_, id: i64| timers.raw_set(id, Value::Nil))?)?;

        let json = lua.create_table()?;
        json.raw_set(
            "encode",
            lua.create_function(|lua, v: Value| {
                let j: Json = lua.from_value(v)?;
                serde_json::to_string(&j).map_err(mlua::Error::external)
            })?,
        )?;
        json.raw_set(
            "decode",
            lua.create_function(|lua, s: String| {
                let j: Json = serde_json::from_str(&s).map_err(mlua::Error::external)?;
                to_lua(lua, &j)
            })?,
        )?;
        self.env.raw_set("json", json)?;
        Ok(())
    }

    /// Runs `f` with the time limit armed.
    /// Capture only the unused portion of this turn. A continuation may shorten,
    /// but never extend, the deadline of its callback.
    pub fn database_budget(&self) -> Result<(), String> {
        let deadline = self.deadline.clone();
        let no_turn = || mlua::Error::runtime("outside VM turn");
        let budget = self
            .lua
            .create_function(move |lua, (): ()| {
                let left = deadline.get().ok_or_else(no_turn)?.saturating_duration_since(Instant::now());
                let deadline = deadline.clone();
                lua.create_function(move |_, (): ()| {
                    let outer = deadline.get().ok_or_else(no_turn)?;
                    deadline.set(Some(outer.min(Instant::now() + left)));
                    Ok(())
                })
            })
            .map_err(err)?;
        // Not for scripts: database.luau takes it and removes it before any of them runs.
        self.api("db").raw_set("_budget", budget).map_err(err)
    }

    pub fn guarded<R>(&self, f: impl FnOnce() -> mlua::Result<R>) -> Result<R, String> {
        // Nested calls (an event fired from a script) keep the outer limit.
        let outer = self.deadline.get();
        if outer.is_none() {
            self.deadline.set(Some(Instant::now() + self.limits.per_call));
        }
        let r = f();
        if outer.is_none() {
            self.deadline.set(None);
        }
        r.map_err(err)
    }

    /// Installs the page callback registry only in a VM with a declared UI page.
    pub fn enable_nui_callbacks(&self) -> Result<(), String> {
        let handlers = self.lua.create_table().map_err(err)?;
        self.lua
            .set_named_registry_value("sixm:nui:handlers", handlers.clone())
            .map_err(err)?;
        self.function(
            "",
            "RegisterNUICallback",
            move |_, (name, f): (String, Function)| {
                if !nui::valid_callback(&name) {
                    return Err(mlua::Error::runtime("invalid NUI callback name"));
                }
                let exists = handlers
                    .raw_get::<Option<Function>>(name.as_str())?
                    .is_some();
                if !exists && handlers.clone().pairs::<Value, Value>().take(128).count() >= 128 {
                    return Err(mlua::Error::runtime("too many NUI callbacks"));
                }
                handlers.raw_set(name, f)
            },
        )
    }

    /// Invokes this VM's callback, under the same per-call budget as resource ticks.
    /// A script may retain cb (e.g. for a timer). It may answer exactly once;
    /// the transport independently expires the request and rejects stale IDs.
    pub fn dispatch_nui(
        &self,
        name: &str,
        data: &Json,
        reply: impl Fn(Result<Json, String>) + 'static,
    ) -> Result<(), String> {
        if !nui::valid_callback(name) {
            return Err("invalid callback".into());
        }
        // Shorter than the general script allowance; nested calls cannot extend it.
        let outer = self.deadline.get();
        let strict = self.strict_nui_deadline.replace(true);
        let cutoff = Instant::now() + self.limits.per_call.min(Duration::from_millis(8));
        self.deadline.set(Some(outer.map_or(cutoff, |d| d.min(cutoff))));
        let result = self.guarded(|| {
            let handlers: Table = self.lua.named_registry_value("sixm:nui:handlers")?;
            let f = handlers
                .raw_get::<Option<Function>>(name)?
                .ok_or_else(|| mlua::Error::runtime("unregistered NUI callback"))?;
            let answered = Cell::new(false);
            let cb = self.lua.create_function(move |_, v: Value| {
                if answered.replace(true) {
                    return Err(mlua::Error::runtime("NUI callback already answered"));
                }
                match nui::message(v) {
                    Ok(j) => reply(Ok(j)),
                    Err(_) => reply(Err("invalid callback response".into())),
                }
                Ok(())
            })?;
            f.call::<()>((to_lua(&self.lua, data)?, cb))
        });
        self.deadline.set(outer);
        self.strict_nui_deadline.set(strict);
        result
    }

    /// Runs a script file of the resource (`chunk` names it in errors).
    pub fn load(&self, chunk: &str, source: &str) -> Result<(), String> {
        self.guarded(|| text(&self.lua, source).set_name(format!("@{}/{chunk}", self.name)).set_environment(self.env.clone()).exec())
    }

    /// Runs `source` and returns its value as JSON (tests, the console).
    pub fn eval(&self, source: &str) -> Result<Json, String> {
        self.guarded(|| {
            let v: Value = text(&self.lua, source).set_name(format!("={}", self.name)).set_environment(self.env.clone()).eval()?;
            self.lua.from_value(v)
        })
    }

    fn args(&self, first: Option<Json>, args: &[Json]) -> Result<MultiValue, String> {
        let mut out = MultiValue::new();
        for a in first.iter().chain(args) {
            out.push_back(to_lua(&self.lua, a).map_err(err)?);
        }
        Ok(out)
    }

    /// Separate from script emit/net events. Host supplies only committed crossings.
    pub fn dispatch_place(&self, kind: &str, args: &[Json]) -> Result<(), String> {
        let a = self.args(None, args)?;
        self.guarded(|| {
            let f: Option<Function> = self.lua.named_registry_value(kind)?;
            if let Some(f) = f { f.call::<()>(a)?; }
            Ok(())
        })
    }

    /// Fires local event `event` with `args`. Returns the handlers' errors.
    pub fn fire(&self, event: &str, args: &[Json]) -> Vec<String> {
        self.fire_with_rollback(event, args, || || ())
    }

    /// As `fire`, with a host checkpoint before each handler. Run the
    /// returned rollback only if that handler fails, before its next sibling.
    pub fn fire_with_rollback<F: FnOnce()>(&self, event: &str, args: &[Json], checkpoint: impl FnMut() -> F) -> Vec<String> {
        let args = match self.args(None, args) {
            Ok(a) => a,
            Err(e) => return vec![e],
        };
        self.guarded(|| Ok(call_each(&self.handlers, event, &args, checkpoint))).unwrap_or_else(|e| vec![e])
    }

    /// Fires local event `event` with `args` as a question: `false` if a
    /// handler returned `false` (it cancels what the event is about), else
    /// `true`. A handler's error doesn't cancel. Also gives the errors.
    pub fn ask(&self, event: &str, args: &[Json]) -> (bool, Vec<String>) {
        let args = match self.args(None, args) {
            Ok(a) => a,
            Err(e) => return (true, vec![e]),
        };
        self.guarded(|| Ok(ask_all(&self.handlers, event, &args))).unwrap_or_else(|e| (true, vec![e]))
    }

    /// Whether the resource listens for local event `event`.
    pub fn handles(&self, event: &str) -> bool {
        matches!(self.handlers.raw_get::<Value>(event), Ok(Value::Table(_)))
    }

    /// Whether the resource listens for net event `event`.
    pub fn listens(&self, event: &str) -> bool {
        matches!(self.net_handlers.raw_get::<Value>(event), Ok(Value::Table(_)))
    }

    /// Fires net event `event` from the other side: `source` (the sending
    /// player, on the server) comes first.
    pub fn fire_net(&self, event: &str, source: Option<u32>, args: &[Json]) -> Vec<String> {
        let args = match self.args(source.map(Json::from), args) {
            Ok(a) => a,
            Err(e) => return vec![e],
        };
        self.guarded(|| Ok(call_all(&self.net_handlers, event, &args))).unwrap_or_else(|e| vec![e])
    }

    /// The resource's commands.
    pub fn commands(&self) -> Vec<CommandInfo> {
        let mut out = Vec::new();
        for (name, c) in self.commands.clone().pairs::<String, Table>().flatten() {
            let details = c.raw_get::<Table>("details").map(|t| t.sequence_values::<String>().flatten().collect()).unwrap_or_default();
            out.push(CommandInfo {
                name,
                help: c.raw_get("help").unwrap_or_default(),
                restricted: c.raw_get("restricted").unwrap_or(false),
                usage: c.raw_get("usage").unwrap_or_default(),
                details,
                complete: c
                    .raw_get::<Table>("complete")
                    .map(|t| {
                        t.sequence_values::<Table>()
                            .flatten()
                            .map(|w| w.sequence_values::<String>().flatten().collect())
                            .collect()
                    })
                    .unwrap_or_default(),
            });
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn command_info(&self, name: &str) -> Option<CommandInfo> {
        self.commands().into_iter().find(|c| c.name == name.to_lowercase())
    }

    /// Runs command `name` for `source` (0: the console or the player
    /// themself) with `args`; `None` if the resource has no such command.
    pub fn command(&self, name: &str, source: u32, args: &[String], raw: &str) -> Option<Result<(), String>> {
        let c: Table = match self.commands.raw_get::<Value>(name.to_lowercase()) {
            Ok(Value::Table(t)) => t,
            _ => return None,
        };
        Some(self.guarded(|| {
            let f: Function = c.raw_get("fn")?;
            let list = self.lua.create_sequence_from(args.iter().cloned())?;
            f.call::<()>((source, list, raw.to_owned()))
        }))
    }

    /// Runs the timers that are due. Returns their errors and those of
    /// calls the host did not wait on.
    pub fn tick(&self) -> Vec<String> {
        let now = Self::now(self.start);
        let mut due: Vec<(i64, Table)> = Vec::new();
        for (id, t) in self.timers.clone().pairs::<i64, Table>().flatten() {
            if t.raw_get::<f64>("at").unwrap_or(f64::MAX) <= now {
                due.push((id, t));
            }
        }
        due.sort_by_key(|(id, _)| *id);
        let mut errors = self.take_errors();
        for (id, t) in due {
            let every: f64 = t.raw_get("every").unwrap_or(0.0);
            if every > 0.0 {
                let _ = t.raw_set("at", now + every);
            } else {
                let _ = self.timers.raw_set(id, Value::Nil);
            }
            let r = self.guarded(|| t.raw_get::<Function>("fn")?.call::<()>(()));
            if let Err(e) = r {
                errors.push(e);
            }
        }
        errors
    }

    /// Errors from calls the host did not wait on.
    pub fn take_errors(&self) -> Vec<String> {
        std::mem::take(&mut *self.errors.borrow_mut())
    }

    /// Bytes its scripts hold now.
    pub fn memory(&self) -> usize {
        self.lua.used_memory()
    }
}

fn add_handler(lua: &Lua, handlers: &Table, event: &str, f: Function) -> mlua::Result<()> {
    let list: Table = match handlers.raw_get::<Value>(event)? {
        Value::Table(t) => t,
        _ => {
            let t = lua.create_table()?;
            handlers.raw_set(event, t.clone())?;
            t
        }
    };
    list.raw_push(f)
}

/// Calls each handler of `event` with `args`; one failing does not stop
/// the others. Returns their errors.
fn call_all(handlers: &Table, event: &str, args: &MultiValue) -> Vec<String> {
    call_each(handlers, event, args, || || ())
}

fn call_each<F: FnOnce()>(handlers: &Table, event: &str, args: &MultiValue, mut checkpoint: impl FnMut() -> F) -> Vec<String> {
    let Ok(Value::Table(list)) = handlers.raw_get::<Value>(event) else { return Vec::new() };
    let mut errors = Vec::new();
    for f in list.sequence_values::<Function>().flatten() {
        let rollback = checkpoint();
        if let Err(e) = f.call::<()>(args.clone()) {
            rollback();
            errors.push(format!("{event}: {}", err(e)));
        }
    }
    errors
}

fn ask_all(handlers: &Table, event: &str, args: &MultiValue) -> (bool, Vec<String>) {
    let Ok(Value::Table(list)) = handlers.raw_get::<Value>(event) else { return (true, Vec::new()) };
    let (mut go_on, mut errors) = (true, Vec::new());
    for f in list.sequence_values::<Function>().flatten() {
        match f.call::<Value>(args.clone()) {
            Ok(Value::Boolean(false)) => go_on = false,
            Ok(_) => {}
            Err(e) => errors.push(format!("{event}: {}", err(e))),
        }
    }
    (go_on, errors)
}

/// JSON as a Lua value: null is nil, arrays and objects plain tables.
pub fn to_lua(lua: &Lua, v: &Json) -> mlua::Result<Value> {
    Ok(match v {
        Json::Null => Value::Nil,
        Json::Bool(b) => Value::Boolean(*b),
        // Luau's numbers are doubles.
        Json::Number(n) => Value::Number(n.as_f64().unwrap_or(0.0)),
        Json::String(s) => Value::String(lua.create_string(s)?),
        Json::Array(a) => {
            let t = lua.create_table_with_capacity(a.len(), 0)?;
            for (i, x) in a.iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, x)?)?;
            }
            Value::Table(t)
        }
        Json::Object(o) => {
            let t = lua.create_table_with_capacity(0, o.len())?;
            for (k, x) in o {
                t.raw_set(k.as_str(), to_lua(lua, x)?)?;
            }
            Value::Table(t)
        }
    })
}

/// A script's values (a host function's arguments) as JSON.
pub fn to_json(lua: &Lua, args: Variadic<Value>) -> mlua::Result<Vec<Json>> {
    args.into_iter().map(|v| if v.is_nil() { Ok(Json::Null) } else { lua.from_value(v) }).collect()
}

/// A Lua value as an [`SVal`]: a function becomes a [`Callback`]; everything
/// else goes through the same JSON conversion as values that cross sides.
fn mlua_to_sval(lua: &Lua, v: Value) -> mlua::Result<SVal> {
    match v {
        Value::Function(f) => Ok(SVal::Function(callback_from_lua(lua, f))),
        Value::Nil => Ok(SVal::Json(Json::Null)),
        other => Ok(SVal::Json(lua.from_value(other)?)),
    }
}

/// An [`SVal`] as a Lua value: a [`Callback`] becomes a Lua function that
/// forwards its arguments and result as JSON.
fn sval_to_mlua(lua: &Lua, s: SVal) -> mlua::Result<Value> {
    match s {
        SVal::Json(j) => to_lua(lua, &j),
        SVal::Function(c) => {
            let f = lua.create_function(move |lua, margs: Variadic<Value>| {
                let jargs = to_json(lua, margs)?;
                let r = c.call(&jargs).map_err(mlua::Error::runtime)?;
                to_lua(lua, &r)
            })?;
            Ok(Value::Function(f))
        }
    }
}

/// A Lua function as a [`Callback`] the host can call with JSON. The handle
/// keeps the function alive and is called within the resource's VM turn.
fn callback_from_lua(lua: &Lua, f: Function) -> Callback {
    let lua = lua.clone();
    Callback::new(move |jargs: &[Json]| {
        let mut mv = MultiValue::new();
        for j in jargs {
            mv.push_back(to_lua(&lua, j).map_err(err)?);
        }
        let ret: Value = f.call(mv).map_err(err)?;
        lua.from_value(ret).map_err(err)
    })
}

#[cfg(test)]
mod tests;
