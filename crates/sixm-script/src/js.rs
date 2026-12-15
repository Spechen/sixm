//! The JavaScript engine, on V8 (rusty_v8).
//!
//! One isolate per resource, the JS twin of [`crate::LuauVm`]: the same
//! sandbox shape (a memory limit, a per-call time limit, and no files,
//! network or processes -- a bare V8 context has none of those), the same
//! built-ins (`print`, `now`, `on`/`emit`, `net.on`, `register_command`,
//! `set_timeout`/`set_interval`/`clear_timer`, `json`), and the same
//! engine-agnostic host functions (via [`crate::abi`]). Values cross as JSON,
//! exactly as they do for Luau, so a JS resource and a Luau one interoperate
//! over events, net and commands with nothing extra.
//!
//! Script functions passed to or returned from host functions (as in the
//! database API and logical areas) are not wired here yet; those host
//! functions stay Luau-only until ported.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::ffi::c_void;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Once};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::abi::{Args, FromScript, IntoScript, SVal};
use crate::{
    COMPLETE_ARGS, COMPLETE_WORDS, CommandInfo, DETAIL_MAX, DETAILS_MAX, Json, Limits, USAGE_MAX,
    WORD_MAX, clip,
};

/// A boxed engine-agnostic host function (its arguments already as [`SVal`]).
type Host = Box<dyn Fn(&[SVal]) -> Result<Vec<SVal>, String>>;

fn ensure_v8() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let platform = v8::new_default_platform(0, false).make_shared();
        v8::V8::initialize_platform(platform);
        v8::V8::initialize();
    });
}

/// A pending timer.
struct Timer {
    at: f64,
    every: f64,
    f: v8::Global<v8::Function>,
}

/// Everything a resource's built-ins and dispatch touch, shared between the
/// VM and the isolate (via a slot) so a built-in callback can reach it.
struct State {
    name: String,
    start: Instant,
    limits: Limits,
    log: Rc<dyn Fn(String)>,
    handlers: RefCell<BTreeMap<String, Vec<v8::Global<v8::Function>>>>,
    net_handlers: RefCell<BTreeMap<String, Vec<v8::Global<v8::Function>>>>,
    commands: RefCell<BTreeMap<String, (v8::Global<v8::Function>, CommandInfo)>>,
    timers: RefCell<BTreeMap<i64, Timer>>,
    next_timer: Cell<i64>,
    errors: RefCell<Vec<String>>,
    /// Boxed host closures, kept alive and pointed at by V8 `External`s.
    hosts: RefCell<Vec<Box<Host>>>,
    /// The deadline for the call in flight (interior, like Luau's).
    deadline: Cell<Option<Instant>>,
    /// The same deadline as whole milliseconds since `start` for the
    /// watchdog, 0 when disarmed.
    deadline_ms: Arc<AtomicU64>,
    /// Set by the heap-limit callback when the resource hit its memory cap.
    oom: Arc<AtomicBool>,
}

impl State {
    fn now(&self) -> f64 {
        self.start.elapsed().as_secs_f64()
    }
}

/// Data the near-heap-limit callback reaches through a raw pointer.
struct HeapData {
    handle: v8::IsolateHandle,
    oom: Arc<AtomicBool>,
}

/// One resource's scripts, in a V8 isolate.
pub(crate) struct JsVm {
    // Dropped top-to-bottom: the context handle first (while the isolate is
    // still alive), then the isolate, then the shared state last (so the host
    // closures the isolate pointed at outlive it).
    context: Option<v8::Global<v8::Context>>,
    isolate: RefCell<v8::OwnedIsolate>,
    state: Rc<State>,
    handle: v8::IsolateHandle,
    watchdog_stop: Arc<AtomicBool>,
    watchdog: Option<JoinHandle<()>>,
    _heap: Box<HeapData>,
}

impl JsVm {
    pub fn new(name: &str, limits: Limits, log: impl Fn(String) + 'static) -> Result<JsVm, String> {
        ensure_v8();
        let params = v8::Isolate::create_params().heap_limits(0, limits.memory);
        let mut isolate = v8::Isolate::new(params);

        let oom = Arc::new(AtomicBool::new(false));
        let mut heap = Box::new(HeapData { handle: isolate.thread_safe_handle(), oom: oom.clone() });
        let heap_ptr: *mut HeapData = &mut *heap;
        isolate.add_near_heap_limit_callback(near_limit, heap_ptr as *mut c_void);

        let deadline_ms = Arc::new(AtomicU64::new(0));
        let start = Instant::now();
        let state = Rc::new(State {
            name: name.to_owned(),
            start,
            limits,
            log: Rc::new(log),
            handlers: RefCell::new(BTreeMap::new()),
            net_handlers: RefCell::new(BTreeMap::new()),
            commands: RefCell::new(BTreeMap::new()),
            timers: RefCell::new(BTreeMap::new()),
            next_timer: Cell::new(1),
            errors: RefCell::new(Vec::new()),
            hosts: RefCell::new(Vec::new()),
            deadline: Cell::new(None),
            deadline_ms: deadline_ms.clone(),
            oom: oom.clone(),
        });
        isolate.set_slot(state.clone());

        let handle = isolate.thread_safe_handle();
        let watchdog_stop = Arc::new(AtomicBool::new(false));
        let (stop, dl, base, wh) = (watchdog_stop.clone(), deadline_ms.clone(), start, isolate.thread_safe_handle());
        let watchdog = std::thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let d = dl.load(Ordering::Acquire);
                if d != 0 && base.elapsed().as_millis() as u64 >= d {
                    wh.terminate_execution();
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });

        let context = {
            v8::scope!(let scope, &mut isolate);
            let context = v8::Context::new(scope, Default::default());
            v8::Global::new(scope, context)
        };

        let vm = JsVm {
            context: Some(context),
            isolate: RefCell::new(isolate),
            state,
            handle,
            watchdog_stop,
            watchdog: Some(watchdog),
            _heap: heap,
        };
        vm.builtins()?;
        Ok(vm)
    }

    pub fn name(&self) -> &str {
        &self.state.name
    }

    pub fn memory(&self) -> usize {
        self.isolate.borrow_mut().get_heap_statistics().used_heap_size()
    }

    pub fn take_errors(&self) -> Vec<String> {
        std::mem::take(&mut self.state.errors.borrow_mut())
    }

    /// Runs `f` in the resource's context under the per-call time budget.
    fn enter<T>(&self, f: impl FnOnce(&mut v8::PinScope) -> Result<T, String>) -> Result<T, String> {
        let outer = self.state.deadline.get();
        let armed = outer.is_none();
        let at = outer.unwrap_or_else(|| Instant::now() + self.state.limits.per_call);
        if armed {
            self.state.deadline.set(Some(at));
            let ms = (at.saturating_duration_since(self.state.start).as_millis() as u64).max(1);
            self.state.deadline_ms.store(ms, Ordering::Release);
        }
        let r = self.run(f);
        if armed {
            self.state.deadline.set(None);
            self.state.deadline_ms.store(0, Ordering::Release);
            self.handle.cancel_terminate_execution();
            if self.state.oom.swap(false, Ordering::AcqRel) {
                return Err("out of memory".into());
            }
            if r.is_err() && Instant::now() >= at {
                return Err(format!("took longer than {} ms: stopped", self.state.limits.per_call.as_millis()));
            }
        }
        r
    }

    fn run<T>(&self, f: impl FnOnce(&mut v8::PinScope) -> Result<T, String>) -> Result<T, String> {
        let mut iso = self.isolate.borrow_mut();
        let context = self.context.as_ref().expect("context");
        v8::scope_with_context!(let scope, &mut *iso, context);
        f(scope)
    }

    pub fn load(&self, chunk: &str, source: &str) -> Result<(), String> {
        let _ = chunk;
        self.enter(|scope| compile_run(scope, source).map(|_| ()))
    }

    pub fn eval(&self, source: &str) -> Result<Json, String> {
        self.enter(|scope| {
            let v = compile_run(scope, source)?;
            Ok(v8_to_json(scope, v))
        })
    }

    pub fn put(&self, name: &str, value: Json) -> Result<(), String> {
        self.enter(|scope| {
            let global = scope.get_current_context().global(scope);
            let key = v8_str(scope, name)?;
            let val = json_to_v8(scope, &value)?;
            global.set(scope, key.into(), val);
            Ok(())
        })
    }

    pub fn host<A, R, F>(&self, table: &str, name: &str, f: F) -> Result<(), String>
    where
        A: FromScript,
        R: IntoScript,
        F: Fn(A) -> Result<R, String> + 'static,
    {
        let boxed: Box<Host> = Box::new(Box::new(move |svals: &[SVal]| {
            let a = A::from_script(&mut Args::new(svals))?;
            f(a)?.into_script()
        }));
        let ptr: *const Host = &*boxed;
        self.state.hosts.borrow_mut().push(boxed);
        let (table, name) = (table.to_owned(), name.to_owned());
        self.enter(move |scope| {
            let ext = v8::External::new(scope, ptr as *mut c_void);
            let func = v8::Function::builder(host_trampoline)
                .data(ext.into())
                .build(scope)
                .ok_or("could not make host function")?;
            put_on(scope, &table, &name, func.into())
        })
    }

    pub fn fire(&self, event: &str, args: &[Json]) -> Vec<String> {
        self.call_handlers(Which::Local, event, args, None)
    }

    pub fn fire_with_rollback<Fn2: FnOnce()>(&self, event: &str, args: &[Json], mut checkpoint: impl FnMut() -> Fn2) -> Vec<String> {
        let handlers = self.state.handlers.borrow().get(event).cloned().unwrap_or_default();
        let mut errors = Vec::new();
        for f in handlers {
            let rollback = checkpoint();
            if let Err(e) = self.call_one(f, args) {
                rollback();
                errors.push(format!("{event}: {e}"));
            }
        }
        errors
    }

    pub fn ask(&self, event: &str, args: &[Json]) -> (bool, Vec<String>) {
        let handlers = self.state.handlers.borrow().get(event).cloned().unwrap_or_default();
        let (mut go_on, mut errors) = (true, Vec::new());
        for f in handlers {
            match self.call_one_value(f, args) {
                Ok(false) => go_on = false,
                Ok(true) => {}
                Err(e) => errors.push(format!("{event}: {e}")),
            }
        }
        (go_on, errors)
    }

    pub fn fire_net(&self, event: &str, source: Option<u32>, args: &[Json]) -> Vec<String> {
        self.call_handlers(Which::Net, event, args, source)
    }

    pub fn handles(&self, event: &str) -> bool {
        self.state.handlers.borrow().contains_key(event)
    }

    pub fn listens(&self, event: &str) -> bool {
        self.state.net_handlers.borrow().contains_key(event)
    }

    pub fn commands(&self) -> Vec<CommandInfo> {
        let mut out: Vec<CommandInfo> = self.state.commands.borrow().values().map(|(_, c)| c.clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn command_info(&self, name: &str) -> Option<CommandInfo> {
        self.state.commands.borrow().get(&name.to_lowercase()).map(|(_, c)| c.clone())
    }

    pub fn command(&self, name: &str, source: u32, args: &[String], raw: &str) -> Option<Result<(), String>> {
        let f = self.state.commands.borrow().get(&name.to_lowercase()).map(|(f, _)| f.clone())?;
        let list: Vec<Json> = args.iter().map(|a| Json::from(a.clone())).collect();
        let all = [Json::from(source), Json::Array(list), Json::from(raw.to_owned())];
        Some(self.call_one(f, &all))
    }

    pub fn tick(&self) -> Vec<String> {
        let now = self.state.now();
        let mut due: Vec<(i64, v8::Global<v8::Function>)> = Vec::new();
        {
            let mut timers = self.state.timers.borrow_mut();
            let ids: Vec<i64> = timers.iter().filter(|(_, t)| t.at <= now).map(|(id, _)| *id).collect();
            for id in ids {
                let keep = {
                    let t = timers.get_mut(&id).unwrap();
                    due.push((id, t.f.clone()));
                    if t.every > 0.0 {
                        t.at = now + t.every;
                        true
                    } else {
                        false
                    }
                };
                if !keep {
                    timers.remove(&id);
                }
            }
        }
        due.sort_by_key(|(id, _)| *id);
        let mut errors = self.take_errors();
        for (_, f) in due {
            if let Err(e) = self.call_one(f, &[]) {
                errors.push(e);
            }
        }
        errors
    }

    // --- internals --------------------------------------------------------

    fn call_handlers(&self, which: Which, event: &str, args: &[Json], source: Option<u32>) -> Vec<String> {
        let map = match which {
            Which::Local => &self.state.handlers,
            Which::Net => &self.state.net_handlers,
        };
        let handlers = map.borrow().get(event).cloned().unwrap_or_default();
        let mut all: Vec<Json> = Vec::with_capacity(args.len() + 1);
        if let Some(s) = source {
            all.push(Json::from(s));
        }
        all.extend_from_slice(args);
        let mut errors = Vec::new();
        for f in handlers {
            if let Err(e) = self.call_one(f, &all) {
                errors.push(format!("{event}: {e}"));
            }
        }
        errors
    }

    fn call_one(&self, f: v8::Global<v8::Function>, args: &[Json]) -> Result<(), String> {
        self.call_one_value(f, args).map(|_| ())
    }

    fn call_one_value(&self, f: v8::Global<v8::Function>, args: &[Json]) -> Result<bool, String> {
        self.enter(|scope| {
            let f = v8::Local::new(scope, &f);
            let recv: v8::Local<v8::Value> = v8::undefined(scope).into();
            let vals: Vec<v8::Local<v8::Value>> = args.iter().map(|a| json_to_v8(scope, a)).collect::<Result<_, _>>()?;
            let ret = f.call(scope, recv, &vals).ok_or_else(|| "a handler failed".to_string())?;
            Ok(!(ret.is_false() || ret.is_null() || ret.is_undefined()))
        })
    }

    fn builtins(&self) -> Result<(), String> {
        self.enter(|scope| {
            macro_rules! builtin {
                ($table:literal, $name:literal, $cb:expr) => {{
                    let func = v8::Function::new(scope, $cb).ok_or("built-in")?;
                    let f: v8::Local<v8::Value> = func.into();
                    put_on(scope, $table, $name, f)?;
                }};
            }
            builtin!("", "print", bi_print);
            builtin!("", "now", bi_now);
            builtin!("", "set_timeout", bi_set_timeout);
            builtin!("", "set_interval", bi_set_interval);
            builtin!("", "clear_timer", bi_clear_timer);
            builtin!("", "on", bi_on);
            builtin!("", "emit", bi_emit);
            builtin!("", "register_command", bi_register_command);
            builtin!("net", "on", bi_net_on);
            let name = json_to_v8(scope, &Json::from(self.state.name.clone()))?;
            put_on(scope, "", "resource", name)?;
            Ok(())
        })?;
        self.load("sixm:prelude", "globalThis.json = { encode: JSON.stringify, decode: JSON.parse };")
    }
}

enum Which {
    Local,
    Net,
}

impl Drop for JsVm {
    fn drop(&mut self) {
        self.watchdog_stop.store(true, Ordering::Release);
        if let Some(w) = self.watchdog.take() {
            let _ = w.join();
        }
        // Drop every V8 handle while the isolate is still alive.
        self.state.handlers.borrow_mut().clear();
        self.state.net_handlers.borrow_mut().clear();
        self.state.commands.borrow_mut().clear();
        self.state.timers.borrow_mut().clear();
        self.context.take();
    }
}

extern "C" fn near_limit(data: *mut c_void, current: usize, _initial: usize) -> usize {
    // SAFETY: `data` is the live `Box<HeapData>` the JsVm keeps.
    let heap = unsafe { &*(data as *const HeapData) };
    heap.oom.store(true, Ordering::Release);
    heap.handle.terminate_execution();
    // A little slack so V8 does not hard-abort before the terminate lands.
    current + (16 << 20)
}

// --- built-in trampolines -------------------------------------------------

fn state_of(scope: &mut v8::PinScope) -> Rc<State> {
    scope.get_slot::<Rc<State>>().expect("state slot").clone()
}

fn bi_print(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    let state = state_of(scope);
    let parts: Vec<String> = (0..args.length()).map(|i| args.get(i).to_rust_string_lossy(scope)).collect();
    (state.log)(format!("[{}] {}", state.name, parts.join(" ")));
}

fn bi_now(scope: &mut v8::PinScope, _args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue<v8::Value>) {
    let n = state_of(scope).now();
    rv.set_double(n);
}

fn bi_on(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    add_handler(scope, args, false);
}

fn bi_net_on(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    add_handler(scope, args, true);
}

fn add_handler(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, net: bool) {
    let event = args.get(0).to_rust_string_lossy(scope);
    let Ok(f) = v8::Local::<v8::Function>::try_from(args.get(1)) else {
        throw(scope, "a handler must be a function");
        return;
    };
    let g = v8::Global::new(scope, f);
    let state = state_of(scope);
    let map = if net { &state.net_handlers } else { &state.handlers };
    map.borrow_mut().entry(event).or_default().push(g);
}

fn bi_emit(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    let event = args.get(0).to_rust_string_lossy(scope);
    let vals: Vec<Json> = (1..args.length()).map(|i| v8_to_json(scope, args.get(i))).collect();
    let state = state_of(scope);
    let handlers = state.handlers.borrow().get(&event).cloned().unwrap_or_default();
    for g in handlers {
        let f = v8::Local::new(scope, &g);
        let recv: v8::Local<v8::Value> = v8::undefined(scope).into();
        let a: Vec<v8::Local<v8::Value>> = vals.iter().filter_map(|j| json_to_v8(scope, j).ok()).collect();
        if f.call(scope, recv, &a).is_none() {
            state.errors.borrow_mut().push(format!("{event}: a handler failed"));
        }
    }
}

fn bi_set_timeout(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, rv: v8::ReturnValue<v8::Value>) {
    add_timer(scope, args, rv, false);
}

fn bi_set_interval(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, rv: v8::ReturnValue<v8::Value>) {
    add_timer(scope, args, rv, true);
}

fn add_timer(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue<v8::Value>, repeat: bool) {
    let ms = args.get(0).number_value(scope).unwrap_or(0.0);
    let Ok(f) = v8::Local::<v8::Function>::try_from(args.get(1)) else {
        throw(scope, "a timer needs a function");
        return;
    };
    let state = state_of(scope);
    let id = state.next_timer.get();
    state.next_timer.set(id + 1);
    let secs = (ms / 1000.0).max(0.0);
    let g = v8::Global::new(scope, f);
    state.timers.borrow_mut().insert(id, Timer { at: state.now() + secs, every: if repeat { secs.max(0.001) } else { 0.0 }, f: g });
    rv.set_double(id as f64);
}

fn bi_clear_timer(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    let id = args.get(0).number_value(scope).unwrap_or(-1.0) as i64;
    state_of(scope).timers.borrow_mut().remove(&id);
}

fn bi_register_command(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _rv: v8::ReturnValue<v8::Value>) {
    let name = args.get(0).to_rust_string_lossy(scope);
    let name = name.trim_start_matches('/').to_lowercase();
    if name.is_empty() || name.contains(char::is_whitespace) {
        throw(scope, "a command's name is one word");
        return;
    }
    let Ok(f) = v8::Local::<v8::Function>::try_from(args.get(1)) else {
        throw(scope, "a command needs a function");
        return;
    };
    let opts = if args.length() > 2 { v8_to_json(scope, args.get(2)) } else { Json::Null };
    let info = command_info(name.clone(), &opts);
    let g = v8::Global::new(scope, f);
    state_of(scope).commands.borrow_mut().insert(name, (g, info));
}

fn host_trampoline(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue<v8::Value>) {
    let Ok(ext) = v8::Local::<v8::External>::try_from(args.data()) else {
        throw(scope, "host function data missing");
        return;
    };
    // SAFETY: the pointer is a `Box<Host>` kept alive in the VM's state.
    let host = unsafe { &*(ext.value() as *const Host) };
    let mut svals: Vec<SVal> = Vec::with_capacity(args.length() as usize);
    for i in 0..args.length() {
        match v8_to_sval(scope, args.get(i)) {
            Ok(s) => svals.push(s),
            Err(e) => {
                throw(scope, &e);
                return;
            }
        }
    }
    match host(&svals) {
        Ok(outs) => match sval_list_to_v8(scope, outs) {
            Some(Ok(v)) => rv.set(v),
            Some(Err(e)) => throw(scope, &e),
            None => {}
        },
        Err(e) => throw(scope, &e),
    }
}

// --- conversions ----------------------------------------------------------

fn v8_str<'s>(scope: &mut v8::PinScope<'s, '_>, s: &str) -> Result<v8::Local<'s, v8::String>, String> {
    v8::String::new(scope, s).ok_or_else(|| "string too long".to_string())
}

fn json_to_v8<'s>(scope: &mut v8::PinScope<'s, '_>, j: &Json) -> Result<v8::Local<'s, v8::Value>, String> {
    match j {
        Json::Null => Ok(v8::null(scope).into()),
        Json::Bool(b) => Ok(v8::Boolean::new(scope, *b).into()),
        Json::Number(n) => Ok(v8::Number::new(scope, n.as_f64().unwrap_or(0.0)).into()),
        Json::String(s) => Ok(v8_str(scope, s)?.into()),
        _ => {
            let text = serde_json::to_string(j).map_err(|e| e.to_string())?;
            let s = v8_str(scope, &text)?;
            v8::json::parse(scope, s).ok_or_else(|| "bad JSON value".to_string())
        }
    }
}

fn v8_to_json(scope: &mut v8::PinScope, v: v8::Local<v8::Value>) -> Json {
    if v.is_null_or_undefined() {
        return Json::Null;
    }
    if v.is_boolean() {
        return Json::Bool(v.is_true());
    }
    if v.is_number() {
        return number_json(v.number_value(scope).unwrap_or(0.0));
    }
    if v.is_string() {
        return Json::String(v.to_rust_string_lossy(scope));
    }
    match v8::json::stringify(scope, v) {
        Some(s) => serde_json::from_str(&s.to_rust_string_lossy(scope)).unwrap_or(Json::Null),
        None => Json::Null,
    }
}

/// A JS number as JSON, as a whole integer when it is one (so `1 + 2` is `3`,
/// not `3.0`, matching Luau), otherwise a float; NaN/±∞ become null.
fn number_json(n: f64) -> Json {
    if n.fract() == 0.0 && n >= i64::MIN as f64 && n <= i64::MAX as f64 {
        return Json::from(n as i64);
    }
    serde_json::Number::from_f64(n).map(Json::Number).unwrap_or(Json::Null)
}

fn v8_to_sval(scope: &mut v8::PinScope, v: v8::Local<v8::Value>) -> Result<SVal, String> {
    if v.is_function() {
        return Err("passing a function to this host call is not supported in JS yet".into());
    }
    Ok(SVal::Json(v8_to_json(scope, v)))
}

/// Turns a host call's return values into one V8 value: none -> nothing set
/// (undefined), one -> itself, several -> an array (JS has no multiple
/// returns).
fn sval_list_to_v8<'s>(scope: &mut v8::PinScope<'s, '_>, mut outs: Vec<SVal>) -> Option<Result<v8::Local<'s, v8::Value>, String>> {
    match outs.len() {
        0 => None,
        1 => Some(sval_to_v8(scope, outs.pop().unwrap())),
        _ => {
            let mut vals = Vec::with_capacity(outs.len());
            for s in outs {
                match sval_to_v8(scope, s) {
                    Ok(v) => vals.push(v),
                    Err(e) => return Some(Err(e)),
                }
            }
            let arr = v8::Array::new_with_elements(scope, &vals);
            Some(Ok(arr.into()))
        }
    }
}

fn sval_to_v8<'s>(scope: &mut v8::PinScope<'s, '_>, s: SVal) -> Result<v8::Local<'s, v8::Value>, String> {
    match s {
        SVal::Json(j) => json_to_v8(scope, &j),
        SVal::Function(_) => Err("returning a function to JS is not supported yet".into()),
    }
}

// --- helpers --------------------------------------------------------------

fn put_on(scope: &mut v8::PinScope, table: &str, name: &str, value: v8::Local<v8::Value>) -> Result<(), String> {
    let global = scope.get_current_context().global(scope);
    if table.is_empty() {
        let key = v8_str(scope, name)?;
        global.set(scope, key.into(), value);
        return Ok(());
    }
    let tkey = v8_str(scope, table)?;
    let obj = match global.get(scope, tkey.into()) {
        Some(v) if v.is_object() => v8::Local::<v8::Object>::try_from(v).map_err(|_| "table")?,
        _ => {
            let o = v8::Object::new(scope);
            global.set(scope, tkey.into(), o.into());
            o
        }
    };
    let key = v8_str(scope, name)?;
    obj.set(scope, key.into(), value);
    Ok(())
}

fn throw(scope: &mut v8::PinScope, msg: &str) {
    if let Some(s) = v8::String::new(scope, msg) {
        let e = v8::Exception::error(scope, s);
        scope.throw_exception(e);
    }
}

fn compile_run<'s>(scope: &mut v8::PinScope<'s, '_>, source: &str) -> Result<v8::Local<'s, v8::Value>, String> {
    let code = v8_str(scope, source)?;
    let script = v8::Script::compile(scope, code, None).ok_or("script did not compile")?;
    script.run(scope).ok_or_else(|| "script failed".to_string())
}

/// Builds a [`CommandInfo`] from `register_command`'s options object.
fn command_info(name: String, opts: &Json) -> CommandInfo {
    let get = |k: &str| opts.get(k);
    let help = get("help").and_then(Json::as_str).unwrap_or_default().to_owned();
    let restricted = get("restricted").and_then(Json::as_bool).unwrap_or(false);
    let usage = clip(get("usage").and_then(Json::as_str).unwrap_or_default(), USAGE_MAX);
    let details = match get("details") {
        Some(Json::Array(a)) => a.iter().filter_map(Json::as_str).take(DETAILS_MAX).map(|s| clip(s, DETAIL_MAX)).collect(),
        _ => Vec::new(),
    };
    let complete = get("complete").map(complete_words).unwrap_or_default();
    CommandInfo { name, help, restricted, usage, details, complete }
}

/// `complete`'s words from JSON: a list of strings (words for the first
/// value) or a list of lists (words per value). Mirrors the Luau reader.
fn complete_words(v: &Json) -> Vec<Vec<String>> {
    let word = |s: &str| (!s.is_empty() && s.chars().count() <= WORD_MAX && !s.contains(char::is_whitespace)).then(|| s.to_owned());
    let words = |a: &Vec<Json>| a.iter().filter_map(Json::as_str).filter_map(word).take(COMPLETE_WORDS).collect::<Vec<_>>();
    let Json::Array(list) = v else { return Vec::new() };
    if matches!(list.first(), Some(Json::String(_))) {
        return vec![words(list)];
    }
    list.iter()
        .take(COMPLETE_ARGS)
        .map(|x| if let Json::Array(a) = x { words(a) } else { Vec::new() })
        .collect()
}
