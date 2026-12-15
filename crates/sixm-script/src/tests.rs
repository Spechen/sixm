use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use serde_json::json;

use super::*;

fn vm() -> (Vm, Rc<RefCell<Vec<String>>>) {
    let printed = Rc::new(RefCell::new(Vec::new()));
    let p = printed.clone();
    (Vm::new("test", Limits { memory: 16 << 20, per_call: Duration::from_millis(200) }, move |l| p.borrow_mut().push(l)).unwrap(), printed)
}

#[test]
fn scripts_are_source_text() {
    let code = mlua::chunk::Compiler::new().compile("reached = 7").unwrap();
    let code = std::str::from_utf8(&code).unwrap().to_owned();
    let (vm, _) = vm();
    assert!(vm.lua().load(&code).set_mode(mlua::chunk::ChunkMode::Binary).into_function().is_ok(), "it is whole");
    assert!(vm.load("t", &code).is_err());
    assert!(vm.eval(&code).is_err());
    assert!(vm.load_fivem("t", &code).is_err());
    assert!(fivem::Manifest::read(&code).is_err());
    assert_eq!(vm.eval("return reached == nil").unwrap(), json!(true));
    // Its source runs as ever, also after a tab or with a comment first.
    for (i, source) in ["reached = 7", "\treached = 7", "-- note\nreached = 7", "--!strict\nreached = 7"].iter().enumerate() {
        vm.load(&i.to_string(), source).unwrap();
        assert_eq!(vm.eval("return reached").unwrap(), json!(7));
        vm.load("again", "reached = nil").unwrap();
    }
}

#[test]
fn the_sandbox_has_no_way_out() {
    let (vm, _) = vm();
    for gone in ["require", "loadstring", "getfenv", "setfenv", "io", "debug", "collectgarbage", "dofile", "load"] {
        assert_eq!(vm.eval(&format!("return {gone} == nil")).unwrap(), json!(true), "{gone} is out");
    }
    assert_eq!(vm.eval("return os.execute == nil and os.getenv == nil and os.remove == nil").unwrap(), json!(true));
    // The built-ins can't be changed (each resource's own globals can).
    assert!(vm.load("t", "string.format = nil").is_err(), "built-ins are read-only");
    vm.load("t", "mine = 5").unwrap();
    assert_eq!(vm.eval("return mine").unwrap(), json!(5));
}

#[test]
fn a_loop_that_never_ends_is_stopped() {
    let (vm, _) = vm();
    let e = vm.load("t", "while true do end").unwrap_err();
    assert!(e.contains("took longer"), "{e}");
    // The resource still works after.
    assert_eq!(vm.eval("return 1 + 1").unwrap(), json!(2));
    // Also inside an event handler.
    vm.load("t", "on('spin', function() while true do end end)").unwrap();
    let errors = vm.fire("spin", &[]);
    assert!(errors.len() == 1 && errors[0].contains("took longer"), "{errors:?}");
}

#[test]
fn memory_is_limited() {
    let (vm, _) = vm();
    let e = vm.load("t", "local t = {} for i = 1, 1e8 do t[i] = string.rep('x', 64) .. i end").unwrap_err();
    assert!(e.contains("memory"), "{e}");
}

#[test]
fn events_reach_every_handler() {
    let (vm, printed) = vm();
    vm.load(
        "t",
        "on('hello', function(a, b) print('one', a, b.x) end)
         on('hello', function() error('boom') end)
         on('hello', function(a) print('three', a) end)",
    )
    .unwrap();
    let errors = vm.fire("hello", &[json!("hi"), json!({"x": 3})]);
    assert_eq!(errors.len(), 1, "one failed: {errors:?}");
    assert!(errors[0].contains("boom"));
    assert_eq!(*printed.borrow(), vec!["[test] one hi 3", "[test] three hi"], "the others still ran");
    assert!(vm.fire("nobody", &[]).is_empty());
}

#[test]
fn net_events_carry_their_source_and_must_be_listened_for() {
    let (vm, printed) = vm();
    vm.load("t", "net.on('chat:message', function(src, text) print(src, text) end)").unwrap();
    assert!(vm.listens("chat:message"));
    assert!(!vm.listens("other"));
    assert!(vm.fire_net("chat:message", Some(7), &[json!("hey")]).is_empty());
    assert_eq!(*printed.borrow(), vec!["[test] 7 hey"]);
}

#[test]
fn null_is_nil_and_json_round_trips() {
    let (vm, _) = vm();
    vm.load("t", "on('n', function(a, b, c) seen = {a == nil, b, c == nil} end)").unwrap();
    vm.fire("n", &[json!(null), json!(2), json!(null)]);
    assert_eq!(vm.eval("return seen").unwrap(), json!([true, 2, true]));
    assert_eq!(vm.eval(r#"return json.decode(json.encode({a = {1, 2}, b = "x"}))"#).unwrap(), json!({"a": [1, 2], "b": "x"}));
}

#[test]
fn commands_run_with_their_arguments() {
    let (vm, printed) = vm();
    vm.load(
        "t",
        "register_command('Kick', function(src, args, raw) print(src, #args, args[1], raw) end, {help = 'kicks', restricted = true})
         register_command('me', function(src, args, raw) print('me', raw) end)",
    )
    .unwrap();
    assert_eq!(
        vm.command_info("kick"),
        Some(CommandInfo {
            name: "kick".into(),
            help: "kicks".into(),
            restricted: true,
            usage: String::new(),
            details: vec![],
            complete: vec![]
        })
    );
    assert_eq!(vm.commands().len(), 2);
    assert_eq!(vm.command("kick", 3, &["4".into(), "bye".into()], "kick 4 bye"), Some(Ok(())));
    assert_eq!(vm.command("nope", 0, &[], "nope"), None);
    assert_eq!(*printed.borrow(), vec!["[test] 3 2 4 kick 4 bye"]);
    assert!(vm.load("t", "register_command('two words', function() end)").is_err());
}

#[test]
fn a_command_says_how_it_is_typed_and_what_its_values_mean() {
    let (vm, _) = vm();
    vm.load(
        "t",
        "register_command('tp', function() end, {help = 'go', usage = '/tp [name]', details = {'name: a player', 'none: your waypoint'}})
         register_command('odd', function() end, {usage = 5, details = 'not a list'})
         register_command('mixed', function() end, {details = {'one', 2, 'three'}})",
    )
    .unwrap();
    let tp = vm.command_info("tp").unwrap();
    assert_eq!(
        (tp.usage.as_str(), tp.details),
        (
            "/tp [name]",
            vec![
                "name: a player".to_owned(),
                "none: your waypoint".to_owned()
            ]
        )
    );
    // A number is taken as text; any other wrong type is left out, not an error.
    let odd = vm.command_info("odd").unwrap();
    assert_eq!((odd.usage.as_str(), odd.details.len()), ("5", 0));
    assert_eq!(
        vm.command_info("mixed").unwrap().details,
        ["one", "2", "three"]
    );
    // Kept short.
    vm.load("long", "register_command('long', function() end, {usage = string.rep('x', 500), details = table.create(40, string.rep('y', 500))})").unwrap();
    let long = vm.command_info("long").unwrap();
    assert_eq!(
        (
            long.usage.chars().count(),
            long.details.len(),
            long.details[0].chars().count()
        ),
        (120, 12, 160)
    );
}

#[test]
fn a_command_lists_the_words_tab_offers_for_its_values() {
    let (vm, _) = vm();
    vm.load(
        "t",
        "register_command('weather', function() end, {complete = {{'rain', 'sunny'}, {'now'}}})
         register_command('blips', function() end, {complete = {'on', 'off'}})
         register_command('odd', function() end, {complete = {{'two words', '', 5, 'ok'}, 'not a list', {'fine'}}})
         register_command('bad', function() end, {complete = 'rain'})",
    )
    .unwrap();
    let words = |name: &str| vm.command_info(name).unwrap().complete;
    assert_eq!(words("weather"), [vec!["rain", "sunny"], vec!["now"]]);
    assert_eq!(
        words("blips"),
        [vec!["on", "off"]],
        "one list: the first value's"
    );
    // Only single words; a list that isn't one stands for no words there.
    assert_eq!(
        words("odd"),
        [vec!["ok".to_owned()], vec![], vec!["fine".to_owned()]]
    );
    assert!(words("bad").is_empty());
    vm.load(
        "long",
        "register_command('long', function() end, {complete = {table.create(200, 'w'), {string.rep('x', 40), 'y'}}})",
    )
    .unwrap();
    assert_eq!(
        words("long").iter().map(Vec::len).collect::<Vec<_>>(),
        [128, 1]
    );
}

#[test]
fn timers_fire_when_due() {
    let (vm, _) = vm();
    let started = Instant::now();
    vm.load(
        "t",
        "count = 0 once = 0
         local id
         id = set_interval(10, function() count = count + 1 if count == 3 then clear_timer(id) end end)
         set_timeout(0, function() once = once + 1 end)",
    )
    .unwrap();
    let count = || vm.eval("return count").unwrap().as_i64().unwrap();
    // As long as it takes: a busy machine may leave long gaps between ticks.
    let limit = Duration::from_secs(10);
    while count() < 3 {
        assert!(started.elapsed() < limit, "the interval fired {} times", count());
        assert!(vm.tick().is_empty());
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(started.elapsed() >= Duration::from_millis(20), "it waited between two runs");
    // Cleared: several more intervals pass without a run.
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(15));
        assert!(vm.tick().is_empty());
    }
    assert_eq!(count(), 3, "the interval ran until cleared");
    assert_eq!(vm.eval("return once").unwrap(), json!(1));
}

#[test]
fn hosts_add_functions() {
    let (vm, _) = vm();
    let got = Rc::new(RefCell::new(Vec::new()));
    let g = got.clone();
    vm.function("net", "emit", move |lua, (name, args): (String, Variadic<Value>)| {
        g.borrow_mut().push((name, to_json(lua, args)?));
        Ok(())
    })
    .unwrap();
    vm.load("t", "net.emit('chat:message', 'hi', nil, {1, 2})").unwrap();
    assert_eq!(*got.borrow(), vec![("chat:message".to_owned(), vec![json!("hi"), json!(null), json!([1, 2])])]);
    // net.on is still there beside the host's emit.
    assert_eq!(vm.eval("return type(net.on)").unwrap(), json!("function"));
}

#[test]
fn resources_do_not_share_globals() {
    let (a, _) = vm();
    let (b, _) = vm();
    a.load("t", "shared = 1").unwrap();
    assert_eq!(b.eval("return shared").unwrap(), json!(null));
}

#[test]
fn a_handler_may_say_no() {
    let vm = Vm::new("t", Limits::SERVER, |_| {}).unwrap();
    assert!(!vm.handles("impact"));
    assert_eq!(vm.ask("impact", &[serde_json::json!(5)]), (true, vec![]), "no handler: yes");
    vm.load("t", "on('impact', function(n) return n < 10 end) on('impact', function() end)").unwrap();
    assert!(vm.handles("impact"));
    assert!(vm.ask("impact", &[serde_json::json!(5)]).0);
    assert!(!vm.ask("impact", &[serde_json::json!(50)]).0, "one false cancels");
    vm.load("u", "on('impact', function() error('oops') end)").unwrap();
    let (yes, errors) = vm.ask("impact", &[serde_json::json!(5)]);
    assert!(yes && errors.len() == 1, "an error doesn't cancel");
}

/// Every script in the repository is source text that loads.
#[test]
fn every_script_we_ship_loads() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for f in std::fs::read_dir(dir).unwrap().flatten() {
            let path = f.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "luau" || e == "lua") {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut all = Vec::new();
    for dir in ["apps/sixm-server/resources", "examples"] {
        walk(&root.join(dir), &mut all);
    }
    assert!(all.len() > 20, "{}", all.len());
    let (vm, _) = vm();
    for path in all {
        let source = std::fs::read_to_string(&path).unwrap();
        let source = if path.extension().is_some_and(|e| e == "lua") { fivem::translate(&source).0 } else { source };
        if let Err(e) = text(vm.lua(), &source).into_function() {
            panic!("{}: {e}", path.display());
        }
    }
}

#[test]
fn host_functions_take_and_return_plain_rust_types() {
    let (vm, _) = vm();
    // Primitives, a tuple argument, and a plain return.
    vm.host("math", "add", |(a, b): (i64, i64)| Ok(a + b)).unwrap();
    assert_eq!(vm.eval("return math.add(2, 40)").unwrap(), json!(42));
    // A missing argument is nil; Option sees it as None.
    vm.host("opt", "or_default", |n: Option<i64>| Ok(n.unwrap_or(-1))).unwrap();
    assert_eq!(vm.eval("return opt.or_default(7)").unwrap(), json!(7));
    assert_eq!(vm.eval("return opt.or_default()").unwrap(), json!(-1));
    // A list in, a list out.
    vm.host("", "reverse", |mut v: Vec<String>| {
        v.reverse();
        Ok(v)
    })
    .unwrap();
    assert_eq!(vm.eval(r#"return reverse({"a","b","c"})"#).unwrap(), json!(["c", "b", "a"]));
    // Several return values, as a FiveM-style (ok, err) pair.
    vm.host("", "checked", |ok: bool| Ok((ok, if ok { None } else { Some("nope".to_owned()) }))).unwrap();
    assert_eq!(vm.eval("local ok, err = checked(false); return {ok, err}").unwrap(), json!([false, "nope"]));
    assert_eq!(vm.eval("local ok, err = checked(true); return {ok, err == nil}").unwrap(), json!([true, true]));
    // A variadic tail, as JSON.
    vm.host("", "count", |rest: Rest| Ok(rest.0.len() as i64)).unwrap();
    assert_eq!(vm.eval("return count(1, 'two', true, nil, 5)").unwrap(), json!(5));
    // An error becomes a Lua error the script can catch.
    vm.host("", "boom", |()| -> Result<(), String> { Err("kaboom".into()) }).unwrap();
    assert_eq!(vm.eval("local ok, e = pcall(boom); return ok").unwrap(), json!(false));
}

#[test]
fn host_functions_pass_callbacks_both_ways() {
    let (vm, _) = vm();
    // A script function handed to the host, called by the host with JSON.
    let seen: Rc<RefCell<Vec<Json>>> = Rc::new(RefCell::new(Vec::new()));
    let s = seen.clone();
    vm.host("", "later", move |cb: Callback| {
        let r = cb.call(&[json!(3), json!(4)]).map_err(|e| e)?;
        s.borrow_mut().push(r);
        Ok(())
    })
    .unwrap();
    vm.load("t", "later(function(a, b) return a * b end)").unwrap();
    assert_eq!(*seen.borrow(), vec![json!(12)]);

    // A host function that returns a callback the script then calls.
    vm.host("", "adder", |n: i64| {
        Ok(Callback::new(move |args: &[Json]| {
            let x = args.first().and_then(Json::as_i64).unwrap_or(0);
            Ok(json!(n + x))
        }))
    })
    .unwrap();
    assert_eq!(vm.eval("local f = adder(10); return f(5)").unwrap(), json!(15));
}

fn js_vm() -> (Vm, Rc<RefCell<Vec<String>>>) {
    let printed = Rc::new(RefCell::new(Vec::new()));
    let p = printed.clone();
    let limits = Limits { memory: 64 << 20, per_call: Duration::from_millis(500) };
    (Vm::with_engine("test", Engine::Js, limits, move |l| p.borrow_mut().push(l)).unwrap(), printed)
}

#[test]
fn js_runs_the_common_builtins() {
    let (vm, printed) = js_vm();
    assert_eq!(vm.engine(), Engine::Js);
    // eval returns the value as JSON.
    assert_eq!(vm.eval("1 + 2").unwrap(), json!(3));
    // print logs with the resource's name.
    vm.load("t", "print('hi', 2)").unwrap();
    assert_eq!(*printed.borrow(), vec!["[test] hi 2".to_string()]);
    // resource name and the json helper.
    assert_eq!(vm.eval("resource").unwrap(), json!("test"));
    assert_eq!(vm.eval("json.decode('[1,2,3]')[1]").unwrap(), json!(2));
    assert_eq!(vm.eval("json.encode({a:1})").unwrap(), json!("{\"a\":1}"));
    // local events: emit runs the handlers.
    vm.load("ev", "globalThis.seen=0; on('ping', n => { globalThis.seen += n }); emit('ping', 5); emit('ping', 7);").unwrap();
    assert_eq!(vm.eval("globalThis.seen").unwrap(), json!(12));
    assert!(vm.handles("ping"));
}

#[test]
fn js_host_functions_and_net() {
    let (vm, _) = js_vm();
    // A host function, one value and several (several come back as an array).
    vm.host("math", "add", |(a, b): (i64, i64)| Ok(a + b)).unwrap();
    assert_eq!(vm.eval("math.add(40, 2)").unwrap(), json!(42));
    vm.host("", "pair", |ok: bool| Ok((ok, if ok { None } else { Some("no".to_owned()) }))).unwrap();
    assert_eq!(vm.eval("pair(true)").unwrap(), json!([true, null]));
    // A net event from the other side, source first.
    vm.load("net", "net.on('hello', (src, msg) => { globalThis.last = [src, msg]; });").unwrap();
    assert!(vm.listens("hello"));
    assert!(vm.fire_net("hello", Some(9), &[json!("yo")]).is_empty());
    assert_eq!(vm.eval("globalThis.last").unwrap(), json!([9, "yo"]));
}

#[test]
fn js_commands_and_timers() {
    let (vm, printed) = js_vm();
    vm.load("cmd", "register_command('greet', (src, args, raw) => { print('hello ' + args[0]); }, {help:'say hi'});").unwrap();
    let info = vm.command_info("greet").expect("command registered");
    assert_eq!(info.help, "say hi");
    printed.borrow_mut().clear();
    vm.command("greet", 0, &["world".to_owned()], "greet world").unwrap().unwrap();
    assert_eq!(*printed.borrow(), vec!["[test] hello world".to_string()]);
    // A timer fires on the next tick.
    vm.load("tm", "globalThis.fired = 0; set_timeout(0, () => { globalThis.fired += 1 });").unwrap();
    assert!(vm.tick().is_empty());
    assert_eq!(vm.eval("globalThis.fired").unwrap(), json!(1));
}

#[test]
fn js_stops_a_runaway_loop() {
    let printed = Rc::new(RefCell::new(Vec::new()));
    let p = printed.clone();
    let limits = Limits { memory: 64 << 20, per_call: Duration::from_millis(100) };
    let vm = Vm::with_engine("slow", Engine::Js, limits, move |l| p.borrow_mut().push(l)).unwrap();
    assert!(vm.eval("while (true) {}").is_err(), "an endless loop is stopped");
    // The VM still works after a stopped call.
    assert_eq!(vm.eval("1 + 1").unwrap(), json!(2));
}
