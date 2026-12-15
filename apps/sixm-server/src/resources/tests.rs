//! The default chat resource, run for real: its server script in this
//! host with a live server and clients, its client script in a VM with the
//! game's functions stood in for.

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use larp_net::server::{ServerOptions, start};
use larp_net::{Client, Event, Identity, PlayerState};
use serde_json::json;

use super::*;

fn shipped() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("resources")
}

fn wait(c: &Client, ms: u64) -> Vec<Event> {
    let until = Instant::now() + Duration::from_millis(ms);
    let mut out = Vec::new();
    while Instant::now() < until {
        out.extend(c.events());
        std::thread::sleep(Duration::from_millis(10));
    }
    out
}

/// The chat lines (`chat:add`) among `events`: (kind, author, text).
fn said(events: &[Event]) -> Vec<(String, String, String)> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Script { name, args } if name == "chat:add" => {
                let m = &args[0];
                Some((m["kind"].as_str()?.to_owned(), m["author"].as_str().unwrap_or("").to_owned(), m["text"].as_str()?.to_owned()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn the_chat_resource_routes_lines() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let l = log.clone();
    let resources = Resources::start(&server, shipped(), Admins::default(), move |line| l.lock().unwrap().push(line));
    assert!(resources.console("resources").contains("chat 1.3: running, sent to players"), "{}", resources.console("resources"));
    let addr = server.addr.to_string();

    let a = Client::connect(&addr, "alice", Identity::generate().unwrap()).unwrap();
    let e = wait(&a, 500);
    assert!(e.iter().any(|e| matches!(e, Event::Resources(r) if r.iter().any(|r| r.name == "chat"))), "told to run chat: {e:?}");
    let sugg = e.iter().find_map(|e| match e {
        Event::Script { name, args } if name == "chat:suggestions" => Some(args[0].clone()),
        _ => None,
    });
    let sugg = sugg.expect("suggestions at join");
    let names: Vec<&str> = sugg.as_array().unwrap().iter().filter_map(|s| s["name"].as_str()).collect();
    assert!(names.contains(&"me") && names.contains(&"w") && !names.contains(&"say"), "the restricted /say is not suggested: {names:?}");
    // /help <command> has something to say for every one of them.
    let bare: Vec<&str> = sugg.as_array().unwrap().iter()
        .filter(|s| s["usage"].as_str().is_none_or(str::is_empty) || s["details"].as_array().is_none_or(Vec::is_empty))
        .filter_map(|s| s["name"].as_str()).collect();
    assert!(bare.is_empty(), "every command says how it is typed and what its values mean: {bare:?}");

    let b = Client::connect(&addr, "bob", Identity::generate().unwrap()).unwrap();
    let c = Client::connect(&addr, "carol", Identity::generate().unwrap()).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let ib = b.view().id.unwrap();
    for (cl, x) in [(&a, 0.0), (&b, 10.0), (&c, 500.0)] {
        cl.send_state(PlayerState { seq: 1, pos: [x, 0.0, 0.0], ..PlayerState::default() });
    }
    std::thread::sleep(Duration::from_millis(300));
    a.events();
    b.events();
    c.events();

    a.emit("chat:message", vec![json!("  hello\u{7} all  ")]);
    a.command("me waves");
    a.command("l close by");
    a.command(&format!("w #{ib} just you"));
    let (la, lb, lc) = (said(&wait(&a, 500)), said(&wait(&b, 10)), said(&wait(&c, 10)));
    let all = ("say".to_owned(), "alice".to_owned(), "hello all".to_owned());
    let me = ("me".to_owned(), "alice".to_owned(), "waves".to_owned());
    let near = ("near".to_owned(), "alice".to_owned(), "close by".to_owned());
    let whisper = ("whisper".to_owned(), "alice".to_owned(), "just you".to_owned());
    assert_eq!(lb, vec![all.clone(), me.clone(), near.clone(), whisper.clone()]);
    assert_eq!(la, lb, "the sender sees its own lines");
    assert_eq!(lc, vec![all, me], "carol is far, and not whispered to");

    // b answers with /r; a sees it.
    b.command("r got it");
    assert!(said(&wait(&a, 400)).contains(&("whisper".to_owned(), "bob".to_owned(), "got it".to_owned())));

    // A burst past the limit: five pass (one was used above), then a line.
    for i in 0..8 {
        c.emit("chat:message", vec![json!(format!("line {i}"))]);
    }
    let lc = said(&wait(&c, 500));
    assert_eq!(lc.iter().filter(|l| l.0 == "say").count(), 5, "{lc:?}");
    assert!(lc.iter().any(|l| l.0 == "system" && l.2.contains("too fast")));

    // Not for players: /say (restricted). For the console: yes.
    c.command("say hi");
    assert!(wait(&c, 300).iter().any(|e| matches!(e, Event::Notice(t) if t.contains("admin"))));
    assert_eq!(resources.console("say from the console"), "");
    assert!(said(&wait(&a, 300)).contains(&("server".to_owned(), "server".to_owned(), "from the console".to_owned())));
    c.command("nothing here");
    assert!(wait(&c, 300).iter().any(|e| matches!(e, Event::Notice(t) if t.contains("unknown command /nothing"))));

    // A leave is said.
    drop(c);
    std::thread::sleep(Duration::from_millis(200));
    assert!(said(&wait(&a, 1500)).iter().any(|l| l.2 == "carol left"));

    // A restart sends the same files again: nothing changes for players.
    assert!(resources.console("restart chat").contains("restarted"));
    assert!(!wait(&a, 300).iter().any(|e| matches!(e, Event::Started(_))));
    assert!(resources.console("stop chat").contains("stopped"));
    assert!(wait(&a, 300).contains(&Event::Stopped("chat".into())));
    drop((a, b, server));
}

#[test]
fn voice_resource_controls_range_and_live_start_stop() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let opts = ServerOptions { bind:"127.0.0.1:0".parse().unwrap(), max_players:8, ..Default::default() };
    let server = rt.block_on(start(opts, |_| {})).unwrap();
    let host = Resources::start(&server, shipped(), Admins::default(), |l| eprintln!("{l}"));
    assert!(host.console("resources").contains("voice 1.3: running, sent to players"));
    let join = |name, x| {
        let c = Client::connect(&server.addr.to_string(), name, Identity::generate().unwrap()).unwrap();
        let events = wait(&c, 350);
        assert!(events.iter().any(|e|matches!(e, Event::Resources(r) if r.iter().any(|r|r.name=="voice"))));
        c.send_state(PlayerState { seq:1, pos:[x,0.0,0.0], ..PlayerState::default() });
        c
    };
    let (a, b) = (join("voice talker", 0.0), join("voice listener", 10.0));
    let _ = wait(&b, 350);
    a.command("voicerange whisper");
    let notices = wait(&a, 350);
    assert!(notices.iter().any(|e|matches!(e, Event::Notice(t) if t.contains("whisper (8 m)"))));
    a.send_voice(1, vec![0x61, 128]);
    let _ = wait(&b, 250);
    assert!(b.take_voice().is_empty());
    a.command("voicerange shout");
    let notices = wait(&a, 350);
    assert!(notices.iter().any(|e|matches!(e, Event::Notice(t) if t.contains("shout (60 m)"))));
    a.send_voice(2, vec![0x61, 128]);
    let _ = wait(&b, 350);
    assert_eq!(b.take_voice().len(), 1);
    assert!(host.console("stop voice").contains("stopped"));
    a.send_voice(3, vec![0x61, 128]);
    let events = wait(&b, 350);
    assert!(events.contains(&Event::Stopped("voice".into())));
    assert!(b.take_voice().is_empty());
    assert!(host.console("start voice").contains("started"));
    let events = wait(&b, 350);
    assert!(events.iter().any(|e|matches!(e, Event::Started(r) if r.name=="voice")));
    a.send_voice(4, vec![0x61, 128]);
    let _ = wait(&b, 350);
    assert_eq!(b.take_voice().len(), 1);
}

/// Another resource puts players on a voice channel by event; a player's
/// client cannot, and stopping voice clears the channels.
#[test]
fn another_resource_joins_players_to_voice_channels() {
    let root = std::env::temp_dir().join(format!("sixm-voice-channels-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("voice")).unwrap();
    std::fs::create_dir_all(root.join("radio")).unwrap();
    std::fs::create_dir_all(root.join("voice/ui")).unwrap();
    for file in ["resource.toml", "server.luau", "client.luau", "ui/index.html", "ui/voicemap.css", "ui/voicemap.js"] {
        std::fs::copy(shipped().join("voice").join(file), root.join("voice").join(file)).unwrap();
    }
    std::fs::write(root.join("radio/resource.toml"), "server_scripts = [\"server.luau\"]\n").unwrap();
    let script = "register_command(\"tune\", function(src, args) emit(\"voice:join\", src, tonumber(args[1])) end)\n\
        register_command(\"untune\", function(src, args) emit(\"voice:leave\", src, tonumber(args[1])) end)\n";
    std::fs::write(root.join("radio/server.luau"), script).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let l = log.clone();
    let host = Resources::start(&server, root.clone(), Admins::default(), move |line| l.lock().unwrap().push(line));
    assert!(host.console("resources").contains("radio") && host.console("resources").contains("voice"));
    let join = |name: &str, x: f32| {
        let c = Client::connect(&server.addr.to_string(), name, Identity::generate().unwrap()).unwrap();
        until("joined", || c.view().id.is_some());
        c.send_state(PlayerState { seq: 1, pos: [x, 0.0, 0.0], ..PlayerState::default() });
        c
    };
    let (talker, far, near) = (join("talker", 0.0), join("far", 100.0), join("near", 5.0));
    let handle = server.handle();
    let id = |c: &Client| c.view().id.unwrap();
    until("positions", || [&talker, &far, &near].iter().all(|c| handle.player(id(c)).is_some_and(|p| p.1.is_some())));
    // Waits for `near`, who is always in range, to hear the frame sent after `seq`.
    let heard_by_near = |seq: u32| {
        talker.send_voice(seq, vec![0x61, 128]);
        until("near hears", || near.view().voice.iter().any(|v| v.1 == seq));
        near.take_voice();
    };

    // A player's client cannot put itself on a channel: only scripts' `emit` reaches the handler.
    far.emit("voice:join", vec![json!(id(&far)), json!(1)]);
    until("the event is dropped", || log.lock().unwrap().iter().any(|l| l.contains("sent event `voice:join`")));
    talker.command("tune 1");
    heard_by_near(1);
    assert!(far.take_voice().is_empty(), "the client's own join did nothing");

    // A resource's join does.
    far.command("tune 1");
    until("far on the channel", || { talker.send_voice(2, vec![0x61, 128]); std::thread::sleep(Duration::from_millis(20)); !far.view().voice.is_empty() });
    far.take_voice();
    // Not a channel they did not join, nor after they leave.
    far.command("untune 1");
    let mut seq = 10;
    until("far off the channel", || {
        far.take_voice();
        seq += 1;
        heard_by_near(seq);
        far.take_voice().is_empty()
    });

    // Stopping voice clears the channels: after a restart they are not on one.
    far.command("tune 1");
    until("far on again", || { talker.send_voice(4, vec![0x61, 128]); std::thread::sleep(Duration::from_millis(20)); !far.view().voice.is_empty() });
    assert!(host.console("restart voice").contains("restarted"));
    far.take_voice();
    near.take_voice();
    heard_by_near(5);
    assert!(far.take_voice().is_empty(), "the restart cleared the channel");
    drop((talker, far, near));
    let _ = std::fs::remove_dir_all(root);
}

/// The client script with the game's functions stood in for: what it drew
/// and sent.
#[derive(Default)]
struct Game {
    pressed: Vec<String>,
    typed: String,
    shown: Vec<String>,
    hidden: bool,
    emitted: Vec<(String, Vec<Json>)>,
    executed: Vec<String>,
    capture: bool,
    text: bool,
}

fn client_vm() -> (Vm, Rc<RefCell<Game>>) {
    let dir = shipped().join("chat");
    let vm = Vm::new("chat", Limits::CLIENT, |l| eprintln!("{l}")).unwrap();
    let g = Rc::new(RefCell::new(Game::default()));
    let s = g.clone();
    vm.function("input", "pressed", move |_, k: String| Ok(s.borrow().pressed.contains(&k))).unwrap();
    let s = g.clone();
    vm.function("input", "typed", move |_, ()| Ok(std::mem::take(&mut s.borrow_mut().typed))).unwrap();
    let s = g.clone();
    vm.function("input", "capture", move |_, on: bool| {
        s.borrow_mut().capture = on;
        Ok(())
    })
    .unwrap();
    let s = g.clone();
    vm.function("input", "text", move |_, on: bool| {
        s.borrow_mut().text = on;
        Ok(())
    })
    .unwrap();
    let s = g.clone();
    vm.function("ui", "show", move |_, (surface, columns, rows): (String, u16, mlua::Table)| {
        assert_eq!((surface.as_str(), columns), ("left", 64));
        let mut lines = Vec::new();
        for row in rows.sequence_values::<mlua::Table>() {
            let row = row?;
            let mut line = String::new();
            for span in row.raw_get::<mlua::Table>("spans")?.sequence_values::<mlua::Table>() {
                let span = span?;
                let col = span.raw_get::<f64>(1)? as usize;
                while line.chars().count() < col {
                    line.push(' ');
                }
                line.push_str(&span.raw_get::<String>(2)?);
            }
            lines.push(line);
        }
        s.borrow_mut().shown = lines;
        Ok(true)
    })
    .unwrap();
    let s = g.clone();
    vm.function("ui", "hide", move |_, _: String| {
        s.borrow_mut().hidden = true;
        Ok(())
    })
    .unwrap();
    let s = g.clone();
    vm.function("net", "emit", move |lua, (name, args): (String, Variadic<Value>)| {
        s.borrow_mut().emitted.push((name, to_json(lua, args)?));
        Ok(())
    })
    .unwrap();
    let s = g.clone();
    vm.function("", "execute", move |_, line: String| {
        s.borrow_mut().executed.push(line);
        Ok(())
    })
    .unwrap();
    vm.function("", "me", |lua, ()| sixm_script::to_lua(lua, &json!({"id": 1, "name": "alice"}))).unwrap();
    vm.load("client.luau", &std::fs::read_to_string(dir.join("client.luau")).unwrap()).unwrap();
    (vm, g)
}

fn tick(vm: &Vm, g: &Rc<RefCell<Game>>, pressed: &[&str], typed: &str) {
    {
        let mut g = g.borrow_mut();
        g.pressed = pressed.iter().map(|s| s.to_string()).collect();
        g.typed = typed.to_owned();
    }
    let errors = vm.fire("tick", &[]);
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn the_chat_box_types_sends_and_shows() {
    let (vm, g) = client_vm();
    tick(&vm, &g, &[], "");
    assert!(g.borrow().shown.is_empty(), "nothing to show yet");

    // T opens it: keys held, text typed; Backspace mends; Enter sends.
    tick(&vm, &g, &["t"], "");
    assert!(g.borrow().capture && g.borrow().text);
    tick(&vm, &g, &[], "helo");
    tick(&vm, &g, &[], "\u{8}lo wörld");
    assert!(g.borrow().shown.iter().any(|l| l.starts_with("> hello wörld")), "{:?}", g.borrow().shown);
    tick(&vm, &g, &[], "\r");
    assert_eq!(g.borrow().emitted, vec![("chat:message".to_owned(), vec![json!("hello wörld")])]);
    assert!(!g.borrow().capture && !g.borrow().text, "closed: the keys are the game's again");

    // / opens it with a /; commands are suggested; a command line runs.
    vm.fire_net("chat:suggestions", None, &[json!([{"name": "me", "help": "an action"}, {"name": "w", "help": "whisper"}])]);
    tick(&vm, &g, &["slash"], "");
    tick(&vm, &g, &[], "m");
    assert!(g.borrow().shown.iter().any(|l| l.contains("/me") && l.contains("an action")), "{:?}", g.borrow().shown);
    tick(&vm, &g, &[], "e waves\r");
    assert_eq!(g.borrow().executed, vec!["me waves"]);

    // Up brings back what was sent; Esc closes without sending.
    tick(&vm, &g, &["t"], "");
    tick(&vm, &g, &["up"], "");
    assert!(g.borrow().shown.iter().any(|l| l.starts_with("> /me waves")), "{:?}", g.borrow().shown);
    tick(&vm, &g, &[], "\u{1b}");
    assert_eq!(g.borrow().executed.len(), 1);

    // Lines from the server, wrapped to the box, coloured by kind.
    let long = "word ".repeat(30);
    vm.fire_net("chat:add", None, &[json!({"kind": "say", "author": "bob", "author_id": 2, "color": [1, 2, 3], "text": long.trim()})]);
    vm.fire_net("chat:add", None, &[json!({"kind": "whisper", "author": "alice", "author_id": 1, "to_name": "bob", "text": "psst"})]);
    tick(&vm, &g, &[], "");
    let shown = g.borrow().shown.clone();
    assert!(shown[0].starts_with("bob: word word"), "{shown:?}");
    assert!(shown.iter().all(|l| l.chars().count() <= 64), "{shown:?}");
    assert!(shown.iter().any(|l| l == "(to bob) psst"), "our own whisper: {shown:?}");

    // /clear is the box's own; the server's commands go on.
    assert!(vm.command("clear", 1, &[], "clear").is_some());
    tick(&vm, &g, &[], "");
    assert!(g.borrow().hidden, "nothing left to show");
}

#[test]
fn story_players_get_their_own_zone() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let _resources = Resources::start(&server, shipped(), Admins::default(), |_| {});
    let handle = server.handle();
    let addr = server.addr.to_string();
    let free = Client::connect(&addr, "free", Identity::generate().unwrap()).unwrap();
    let story = Client::connect(&addr, "story", Identity::generate().unwrap()).unwrap();
    wait(&free, 500);
    let (f, s) = (free.view().id.unwrap(), story.view().id.unwrap());
    free.emit("sixm:mode", vec![json!(false)]);
    story.emit("sixm:mode", vec![json!(true)]);
    wait(&free, 500);
    assert_eq!((handle.zone(f), handle.zone(s)), (Some(0), Some(1)));
    // Neither crosses over.
    free.command("zone 1");
    story.command("zone 0");
    wait(&free, 500);
    assert_eq!((handle.zone(f), handle.zone(s)), (Some(0), Some(1)));
    // A cutscene is watched alone; free roam has no such zone.
    free.emit("sixm:scene", vec![json!(true)]);
    story.emit("sixm:scene", vec![json!(true)]);
    wait(&free, 500);
    assert_eq!((handle.zone(f), handle.zone(s)), (Some(0), Some(1000 + s)));
    story.emit("sixm:scene", vec![json!(false)]);
    wait(&free, 500);
    assert_eq!(handle.zone(s), Some(1));
    // Story off: back to free roam.
    story.emit("sixm:mode", vec![json!(false)]);
    wait(&free, 500);
    assert_eq!(handle.zone(s), Some(0));
}

#[test]
fn nui_manifest_builds_a_ui_only_hashed_bundle() {
    let dir = std::env::temp_dir().join(format!("sixm-nui-manifest-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let unique = dir.join("first.html");
    std::fs::write(&unique, "<p>Hello SixM</p>").unwrap();
    let manifest: Manifest = toml::from_str("ui_page='first.html'\nfiles=['first.html']").unwrap();
    let bundle = client_bundle("welcome", &dir, &manifest, None).unwrap();
    assert!(bundle.is_whole());
    assert!(bundle.scripts.is_empty());
    let (page, assets) = sixm_script::nui::unpack(&bundle.files, &bundle.scripts)
        .unwrap()
        .unwrap();
    assert_eq!(page, "first.html");
    assert_eq!(assets[&page], b"<p>Hello SixM</p>");
    let wrong: Manifest = toml::from_str("ui_page='../first.html'").unwrap();
    assert!(client_bundle("welcome", &dir, &wrong, None).is_err());
    std::fs::remove_file(unique).unwrap();
    let _ = std::fs::remove_dir(dir);
}

/// The same manifest, assets, script, slash command and echo route shipped to authors.
#[test]
fn nui_demo_resource_runs_command_and_callback() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/nui_demo");
    let manifest: Manifest = toml::from_str(&std::fs::read_to_string(dir.join("resource.toml")).unwrap()).unwrap();
    let bundle = client_bundle("nui_demo", &dir, &manifest, None).unwrap();
    let (entry, assets) = sixm_script::nui::unpack(&bundle.files, &bundle.scripts).unwrap().unwrap();
    assert_eq!(entry, "ui/index.html");
    assert!(assets.contains_key("ui/main.js") && assets.contains_key("ui/main.css"));
    assert!(!assets.contains_key("client.luau"));
    let vm = Vm::new("nui_demo", Limits::CLIENT, |_| {}).unwrap();
    vm.enable_nui_callbacks().unwrap();
    let events = Rc::new(RefCell::new(Vec::<Json>::new()));
    let trace = events.clone();
    vm.function("", "SendNUIMessage", move |_, v:Value| {trace.borrow_mut().push(sixm_script::nui::message(v)?); Ok(true)}).unwrap();
    vm.function("", "SetNuiFocus", |_, _: (bool,bool)| Ok(true)).unwrap();
    vm.function("", "SetNuiFocusKeepInput", |_, _: bool| Ok(true)).unwrap();
    for file in &bundle.scripts {vm.load(file, &bundle.files[file]).unwrap();}
    vm.command("nuidemo", 0, &[], "nuidemo").unwrap().unwrap();
    assert_eq!(events.borrow()[0]["action"], "open");
    let echoed=Rc::new(RefCell::new(None)); let reply=echoed.clone();
    vm.dispatch_nui("echo", &json!({"value":"Trai"}),move |answer| *reply.borrow_mut()=Some(answer.unwrap())).unwrap();
    assert_eq!(echoed.borrow().as_ref().unwrap(), &json!({"ok":true,"value":"Trai"}));
    vm.dispatch_nui("close",&Json::Null,|r|assert_eq!(r.unwrap()["ok"],true)).unwrap();
    assert_eq!(events.borrow().last().unwrap()["action"],"close");
}

/// A resource as FiveM's servers have them, in a folder of its own.
fn fivem_folder(tag: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("sixm-fx-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("demo");
    for d in ["ui/img", "stream", "secret"] {
        std::fs::create_dir_all(dir.join(d)).unwrap();
    }
    for (path, text) in [
        (
            "fxmanifest.lua",
            r#"fx_version 'cerulean'
game 'gta5'
version '2.1'
shared_script 'config.lua'
client_scripts { 'client/*.lua', 'client.lua', '@other/lib.lua' }
server_scripts { 'server.lua' }
files { 'ui/**/*', 'locale.json', 'stream/car.yft', '*.lua' }
ui_page 'ui/index.html'
dependency 'other'"#,
        ),
        ("config.lua", "Config = { name = 'demo' }"),
        ("client.lua", "RegisterNetEvent('demo:hi', function(v) got = v end)"),
        (
            "server.lua",
            r#"RegisterNetEvent('demo:ask', function(a)
                local src = source
                SetResourceKvpInt('asked', GetResourceKvpInt('asked') + 1)
                Wait(10)
                TriggerClientEvent('demo:hi', src, { name = Config.name, a = a, times = GetResourceKvpInt('asked'), version = GetResourceMetadata(GetCurrentResourceName(), 'version') })
            end)
            RegisterCommand('demo', function(source, args) print('from ' .. source .. ' ' .. args[1]); SaveResourceFile(GetCurrentResourceName(), 'out.json', json.encode(args)) end)
            print(LoadResourceFile(GetCurrentResourceName(), '../../x'), LoadResourceFile(GetCurrentResourceName(), 'locale.json'), SaveResourceFile(GetCurrentResourceName(), 'server.lua', 'x'))
            function never() ESXGetThing() end"#,
        ),
        ("locale.json", "{}"),
        ("ui/index.html", "<p>hi</p>"),
    ] {
        std::fs::write(dir.join(path), text).unwrap();
    }
    std::fs::write(dir.join("ui/img/a.png"), [0x89u8, 0xff, 0, 1]).unwrap();
    std::fs::write(dir.join("stream/car.yft"), [0u8, 0xff, 0xfe]).unwrap();
    root
}

#[test]
fn a_fivem_folder_becomes_a_bundle_without_its_server_code() {
    let root = fivem_folder("bundle");
    let dir = root.join("demo");
    let (m, fx) = fivem::load(&dir, "fxmanifest.lua").unwrap();
    assert_eq!(m.client_scripts, ["config.lua", "client.lua"]);
    assert_eq!(m.server_scripts, ["config.lua", "server.lua"]);
    let b = client_bundle("demo", &dir, &m, Some(&fx)).unwrap();
    assert!(b.files.contains_key("locale.json") && b.files.contains_key("ui/img/a.png"));
    assert!(!b.files.contains_key("server.lua"), "{:?}", b.files.keys());
    let notes = fx.notes.join("\n");
    for n in ["@other/lib.lua", "client/*.lua", "stream/", "other: exports"] {
        assert!(notes.contains(n), "{n} in {notes}");
    }
    let (page, assets) = sixm_script::nui::unpack(&b.files, &b.scripts).unwrap().unwrap();
    assert_eq!((page.as_str(), assets["ui/img/a.png"].as_slice()), ("ui/index.html", &[0x89u8, 0xff, 0, 1][..]));
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn a_fivem_resource_runs_on_the_server() {
    let root = fivem_folder("run");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let l = lines.clone();
    let r = Resources::start(&server, root.clone(), Admins::default(), move |line| l.lock().unwrap().push(line));
    let a = Client::connect(&server.addr.to_string(), "alice", Identity::generate().unwrap()).unwrap();
    wait(&a, 500);
    a.emit("demo:ask", vec![serde_json::json!(5)]);
    let e = wait(&a, 500);
    let got = e.iter().find_map(|e| match e {
        Event::Script { name, args } if name == "demo:hi" => Some(args[0].clone()),
        _ => None,
    });
    assert_eq!(got, Some(serde_json::json!({"name": "demo", "a": 5, "times": 1, "version": "2.1"})), "{e:?}");
    r.console("demo one two");
    let said = lines.lock().unwrap().join("\n");
    assert!(said.contains("from 0 one") && said.contains("nil {} false"), "{said}");
    assert!(said.contains("doesn't have: ESXGetThing"), "{said}");
    assert_eq!(std::fs::read_to_string(root.join("demo/out.json")).unwrap(), r#"["one","two"]"#);
    a.close();
    let _ = std::fs::remove_dir_all(root);
}

/// What a script stores when a player leaves is on the disk before a server
/// that stops has ended.
#[test]
fn a_stopping_server_keeps_what_player_left_stores() {
    let root = std::env::temp_dir().join(format!("sixm-goodbye-{}", std::process::id()));
    let dir = root.join("keeper");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("resource.toml"), "server_scripts = [\"server.luau\"]\n").unwrap();
    let script = "on(\"player_left\", function(p)\n\
        local till = os.clock() + 0.05\n\
        while os.clock() < till do end\n\
        store.set(\"last\", p.name)\nend)\n";
    std::fs::write(dir.join("server.luau"), script).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let mut server = rt.block_on(start(options, |_| {})).unwrap();
    let r = Resources::start(&server, root.clone(), Admins::default(), |l| eprintln!("{l}"));
    let a = Client::connect(&server.addr.to_string(), "alice", Identity::generate().unwrap()).unwrap();
    wait(&a, 500);
    assert!(a.joined());
    assert!(rt.block_on(server.goodbye()) && r.settle(Duration::from_secs(2)));
    assert!(crate::store::flush(Duration::from_secs(2)));
    let kept = std::fs::read_to_string(dir.join("store.json")).unwrap();
    assert!(kept.contains("alice"), "{kept}");
    a.close();
    let _ = std::fs::remove_dir_all(root);
}

/// `examples/fivem_port`, as the porting guide has it: the script as FiveM
/// has it, ported with the bridge, and written anew.
#[test]
fn the_porting_guides_examples_run() {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for e in std::fs::read_dir(from).unwrap().flatten() {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
    let examples = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    for version in ["original", "quick_port", "full_port"] {
        let root = std::env::temp_dir().join(format!("sixm-port-{version}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        copy(&examples.join("fivem_port").join(version), &root.join("meetup"));
        copy(&examples.join("sixm_bridge"), &root.join("sixm_bridge"));
        let rt = tokio::runtime::Runtime::new().unwrap();
        let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
        let server = rt.block_on(start(options, |_| {})).unwrap();
        let lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let l = lines.clone();
        let owner = Identity::generate().unwrap();
        let admins = Admins::default();
        admins.write().unwrap().insert(owner.public_hex());
        let _r = Resources::start(&server, root.clone(), admins, move |line| l.lock().unwrap().push(line));
        let a = Client::connect(&server.addr.to_string(), "alice", owner).unwrap();
        let b = Client::connect(&server.addr.to_string(), "bob", Identity::generate().unwrap()).unwrap();
        wait(&a, 400);
        for (c, x) in [(&a, 10.0), (&b, 300.0)] {
            c.send_state(PlayerState { seq: 1, pos: [x, 20.0, 30.0], ..PlayerState::default() });
        }
        wait(&a, 300);
        let log = || lines.lock().unwrap().join("\n");
        assert!(log().contains("meetup 1.0 started") && !log().contains("doesn't have"), "{version}: {}", log());

        let heard = |e: &[Event], text: &str| said(e).iter().any(|(_, _, t)| t.contains(text));
        b.command("meet");
        assert!(heard(&wait(&b, 400), "No meet is set yet."), "{version}");
        // Admins only.
        b.command("setmeet");
        assert!(!heard(&wait(&b, 400), "The meet has moved."), "{version}");
        a.command("setmeet");
        assert!(heard(&wait(&b, 400), "The meet has moved."), "{version}: {}", log());

        b.command("meet");
        let e = wait(&b, 400);
        let go = |wanted: &str, e: &[Event]| e.iter().find_map(|e| match e {
            Event::Script { name, args } if name == wanted => Some(args.clone()),
            _ => None,
        });
        match version {
            "quick_port" => assert_eq!(go("sixm_bridge:teleport", &e).map(|a| a.iter().filter_map(Json::as_f64).collect::<Vec<_>>()), Some(vec![10.0, 20.0, 30.0]), "{e:?}"),
            _ => assert_eq!(go("meetup:go", &e).map(|a| (a[0]["x"].as_f64(), a[0]["z"].as_f64())), Some((Some(10.0), Some(30.0))), "{e:?}"),
        }
        b.command("meetcar");
        let e = wait(&b, 400);
        let cars = e.iter().filter(|e| matches!(e, Event::Object(_))).count();
        // The script as it was asks the game for the car, which has no such function yet.
        assert_eq!(cars, usize::from(version != "original"), "{version}: {e:?} {}", log());
        assert!(!log().contains("error"), "{version}: {}", log());
        a.close();
        b.close();
        let _ = std::fs::remove_dir_all(root);
    }
}

#[test]
fn equipment_grants_are_local_to_one_recipient_and_limited() {
    for (policy, granted) in [("admins", false), ("everyone", true), ("nobody", false), ("bad", false)] {
        let vm = Vm::new("weapons", Limits::SERVER, |_| {}).unwrap();
        vm.set("weapon_list", "pistol 362c337e\nspistol 362c337e\n").unwrap();
        vm.load("fixture", r#"
            clock, count, admin = 0, 0, false
            function now() return clock end
            function is_admin(id) return admin end
            function player(id) return if id == 7 then {pos={}} else nil end
            function net.emit(id, event, key)
                assert(id == 7)
                if event == "weapons:apply" then
                    assert(key == "362c337e")
                    count += 1
                end
            end
        "#).unwrap();
        let src = include_str!("../../resources/weapons/server.luau")
            .replace("local access = \"admins\"", &format!("local access = \"{policy}\""));
        vm.load("server.luau", &src).unwrap();
        let run = |query: &str| {
            vm.load("advance", "clock += 3").unwrap();
            vm.command("weapon", 7, &[query.to_owned()], "").unwrap().unwrap();
        };
        run("pis");
        run(".*");
        run("");
        assert!(vm.fire_net("weapons:script", Some(7), &[json!(7), json!("pistol")]).is_empty());
        assert!(vm.fire_net("weapons:pick", Some(7), &[json!("pistol"), json!(8)]).is_empty());
        assert_eq!(vm.eval("return count").unwrap(), json!(0));
        run("PISTOL");
        assert!(vm.fire("weapons:script", &[json!(7), json!("pistol")]).is_empty());
        assert_eq!(vm.eval("return count").unwrap(), json!(u8::from(granted)));
        vm.load("admin", "admin = true; clock += 3").unwrap();
        assert!(vm.fire("weapons:script", &[json!(7), json!("spis")]).is_empty());
        let extra = u8::from(policy == "admins" || granted);
        assert_eq!(vm.eval("return count").unwrap(), json!(u8::from(granted) + extra));
    }
}

#[test]
fn equipment_polls_once_and_older_clients_do_not_need_the_bridge() {
    let vm = Vm::new("weapons", Limits::CLIENT, |_| {}).unwrap();
    vm.load("fixture", "ui = { notify = function(text) notice = text end }; starts, polls = 0, 0").unwrap();
    vm.load("client.luau", include_str!("../../resources/weapons/client.luau")).unwrap();
    let receive = || assert!(vm.fire_net("weapons:apply", None, &[json!("362c337e")]).is_empty());
    receive();
    vm.load("bridge", r#"
        function weapon_step(key)
            if key then starts += 1; return "waiting" end
            polls += 1
            return "done"
        end
    "#).unwrap();
    receive();
    assert!(vm.fire_net("weapons:apply", None, &[json!("ccca787d")]).is_empty());
    assert_eq!(vm.eval("return notice").unwrap(), json!("Still waiting for your last choice. Try again when it finishes."));
    for _ in 0..3 { assert!(vm.fire("tick", &[]).is_empty()); }
    assert_eq!(vm.eval("return {starts, polls}").unwrap(), json!([1, 1]));
}

#[test]
fn equipment_categories_are_navigation_not_grants() {
    let vm = Vm::new("weapons", Limits::SERVER, |_| {}).unwrap();
    vm.set("weapon_list", include_str!("../../resources/weapons/weapons.txt")).unwrap();
    vm.load("fixture", r#"
        clock, grants = 0, 0
        function now() return clock end
        function is_admin(id) return id == 7 end
        function player(id) return {pos={}} end
        function net.emit(id, event, data, restricted)
            assert(id == 7)
            if event == "weapons:apply" then
                assert(data == "ccca787d")
                grants += 1
            elseif event == "weapons:page" then
                assert(restricted and table.find(data.tools, "fishing-rod"))
                assert(not table.find(data.tools, "camera"))
            else
                assert(event == "chat:add")
            end
        end
    "#).unwrap();
    vm.load("server.luau", include_str!("../../resources/weapons/server.luau")).unwrap();
    assert!(vm.fire_net("weapons:list", Some(7), &[]).is_empty());
    for query in ["", "tools", "camera", "grenade", "ccca787d", "fishing-rod"] {
        vm.load("advance", "clock += 3").unwrap();
        vm.command("weapon", 7, &[query.to_owned()], "").unwrap().unwrap();
    }
    vm.load("advance", "clock += 2").unwrap();
    assert!(vm.fire_net("weapons:pick", Some(7), &[json!("fishing-rod")]).is_empty());
    assert_eq!(vm.eval("return grants").unwrap(), json!(1));
}

/// Waits until `ok`, 10 s at most.
fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !ok() {
        assert!(Instant::now() < end, "never: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `/time` and `/weather`: an admin's change reaches every player, another
/// player's is refused, and a wrong value changes nothing.
#[test]
fn admins_set_the_time_and_weather() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    server.set_world(|w| w.ms_per_minute = 0);
    let boss = Identity::generate().unwrap();
    let admins = Admins::default();
    admins.write().unwrap().insert(boss.public_hex());
    let resources = Resources::start(&server, shipped(), admins, |_| {});
    let addr = server.addr.to_string();
    let a = Client::connect(&addr, "alice", boss).unwrap();
    let b = Client::connect(&addr, "bob", Identity::generate().unwrap()).unwrap();
    until("both in", || server.players().len() == 2);
    // Types a line and waits for the server's answer with `part` in it.
    let says = |c: &Client, line: &str, part: &str| {
        c.command(line);
        until(&format!("`{part}` after /{line}"), || c.events().iter().any(|e| matches!(e, Event::Notice(t) if t.contains(part))));
    };
    let clock = || { let w = server.world(); (w.hour, w.minute, w.ms_per_minute) };
    let seen = |h, m| until("bob sees the time", || b.view().world_now().is_some_and(|w| (w.hour, w.minute) == (h, m)));
    let seen_weather = |name| until("bob sees the weather", || b.view().world_now().is_some_and(|w| w.weather == crate::joaat(name)));

    says(&b, "time 03:00", "admin");
    says(&b, "weather thunder now", "admin");
    assert_eq!((clock(), server.world().weather), ((12, 0, 0), 0));

    says(&a, "time 21:30", "21:30");
    assert_eq!(clock(), (21, 30, 0));
    seen(21, 30);
    says(&a, "time 25:00", "didn't work");
    assert_eq!(clock(), (21, 30, 0));

    // Run starts a stopped clock, and leaves a running one's pace alone.
    says(&a, "time run", "now.");
    assert_eq!(clock().2, 2000);
    server.set_world(|w| w.ms_per_minute = 5000);
    says(&a, "time run", "now.");
    assert_eq!(clock().2, 5000);
    says(&a, "time freeze", "stopped");
    assert_eq!(clock().2, 0);
    says(&a, "time run", "now.");
    assert_eq!(clock().2, 5000, "back to the pace before the freeze");

    says(&a, "weather Rain now", "Weather: rain.");
    assert_eq!(server.world().weather, crate::joaat("rain"));
    seen_weather("rain");
    says(&a, "weather snowstorm", "no weather");
    assert_eq!(server.world().weather, crate::joaat("rain"), "a wrong name changes nothing");
    says(&a, "weather fog", "Weather: fog");
    says(&a, "weather clear", "Next weather");
    assert_eq!(server.world().weather, crate::joaat("fog"), "a blend is not cut short");
    // The server's beat leaves the waiting one alone while the blend runs.
    assert!(crate::weather::beat(&server.handle()).is_none());
    assert_eq!(server.world().weather, crate::joaat("fog"));
    // And a newer one replaces it.
    says(&a, "weather rain now", "Weather: rain.");
    assert!(crate::weather::beat(&server.handle()).is_none());
    assert_eq!(server.world().weather, crate::joaat("rain"));
    drop((a, b, resources, server));
}

/// Changing the world often must not hold its clock up.
#[test]
fn the_clock_runs_on_through_many_changes() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    // A game second every 83 ms, a change about every 20.
    let first = server.set_world(|w| w.ms_per_minute = 5000).day_seconds();
    let from = Instant::now();
    while from.elapsed() < Duration::from_secs(2) {
        server.set_world(|w| w.ambient = !w.ambient);
        std::thread::sleep(Duration::from_millis(20));
    }
    let ran = server.world().day_seconds() - first;
    let real = from.elapsed().as_millis() as u32 * 60 / 5000;
    assert!(ran.abs_diff(real) <= 2, "{ran} game seconds, {real} expected");
}

#[test]
fn reconnect_and_chat_restart_keep_scenes_private_and_allow_exit() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(start(ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), ..Default::default() }, |_| {})).unwrap();
    let resources = Resources::start(&server, shipped(), Admins::default(), |_| {});
    let addr = server.addr.to_string();
    let key = Identity::generate().unwrap();
    let join = || {
        let c = Client::connect(&addr, "scene", Identity::from_pkcs8(key.pkcs8()).unwrap()).unwrap();
        until("joined", || c.view().id.is_some());
        c
    };
    let a = join();
    let id = a.view().id.unwrap();
    let zone = |n| until("expected zone", || server.zone(id) == Some(n));
    let scene = |c: &Client| {
        c.emit("sixm:mode", vec![json!(true)]);
        zone(1);
        c.emit("sixm:scene", vec![json!(true)]);
        zone(1000 + id);
    };
    scene(&a);
    let b = Client::connect(&addr, "second", Identity::generate().unwrap()).unwrap();
    until("second joined", || b.view().id.is_some());
    let other = b.view().id.unwrap();
    assert_ne!(id, other);
    assert_eq!(server.zone(other), Some(0));
    b.emit("sixm:mode", vec![json!(true)]);
    b.emit("sixm:scene", vec![json!(true)]);
    until("two separate scenes", || server.zone(other) == Some(1000 + other));
    a.close_for_now();
    let mut a = join();
    zone(1000 + id);
    a.emit("sixm:mode", vec![json!(true)]);
    a.command("players");
    until("mode processed", || said(&a.events()).iter().any(|m| m.2.contains(" in: ")));
    zone(1000 + id);
    a.emit("sixm:scene", vec![json!(true)]);
    zone(1000 + id);
    a.emit("sixm:mode", vec![json!(false)]);
    zone(0);
    for story in [false, true] {
        scene(&a);
        a.close();
        until("really left", || server.zone(id).is_none());
        a = join();
        assert_eq!(a.view().id, Some(id));
        zone(0);
        if story {
            scene(&a);
            assert!(resources.console("restart chat").contains("restarted"));
            a.emit("sixm:scene", vec![json!(false)]);
            zone(1);
        } else {
            a.emit("sixm:mode", vec![json!(false)]);
            zone(0);
        }
    }
    assert_eq!(server.zone(other), Some(1000 + other));
}

#[test]
fn only_admins_move_players_and_respect_the_targets_mode() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(start(ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), ..Default::default() }, |_| {})).unwrap();
    let boss = Identity::generate().unwrap();
    let admins = Admins::default();
    admins.write().unwrap().insert(boss.public_hex());
    let resources = Resources::start(&server, shipped(), admins, |_| {});
    let addr = server.addr.to_string();
    let a = Client::connect(&addr, "admin", boss).unwrap();
    let b = Client::connect(&addr, "player", Identity::generate().unwrap()).unwrap();
    until("suggestions without zone", || b.events().iter().any(|e| matches!(e,
        Event::Script { name, args } if name == "chat:suggestions"
            && args[0].as_array().unwrap().iter().all(|s| s["name"] != "zone"))));
    // An admin's include the admins' own, with how to type them.
    until("an admin's suggestions with zone and time", || a.events().iter().any(|e| matches!(e,
        Event::Script { name, args } if name == "chat:suggestions"
            && args[0].as_array().unwrap().iter().any(|s| s["name"] == "zone")
            && args[0].as_array().unwrap().iter().any(|s| s["name"] == "time" && s["usage"].as_str().is_some_and(|u| u.starts_with("/time"))))));
    let id = b.view().id.unwrap();
    b.command("zone 5");
    until("admin only", || b.events().iter().any(|e| matches!(e, Event::Notice(t) if t.contains("admin"))));
    let command = |args: &str, reply: &str| {
        a.command(&format!("zone {args}"));
        until(reply, || said(&a.events()).iter().any(|m| m.2.contains(reply)));
    };
    command("7", "you are in zone 7");
    command("#bad 0", "player number");
    command("#99999 0", "no player");
    command(&format!("#{id} 1000"), "0 to 999");
    command(&format!("#{id} 1e2"), "0 to 999");
    command(&format!("#{id} 1"), "is for story mode");
    assert_eq!(server.zone(id), Some(0));
    command(&format!("#{id} 8"), "is in zone 8");
    command(&format!("#{id} 0"), "is in zone 0");
    b.emit("sixm:mode", vec![json!(true)]);
    b.emit("sixm:scene", vec![json!(true)]);
    until("private scene", || server.zone(id) == Some(1000 + id));
    assert!(resources.console("restart chat").contains("restarted"));
    command(&format!("#{id} 0"), "story mode stays");
    command(&format!("#{id} 1"), "is in zone 1");
    assert_eq!(server.zone(id), Some(1));
    assert_eq!(server.zone(a.view().id.unwrap()), Some(7));
    let grid = 0x5243_0001;
    assert!(server.handle().set_zone(id, grid));
    b.emit("sixm:mode", vec![json!(true)]);
    b.command("players");
    until("still on the grid", || said(&b.events()).iter().any(|m| m.2.contains(" in: ")));
    assert_eq!(server.zone(id), Some(grid));
    assert!(resources.console("restart chat").contains("restarted"));
    command(&format!("#{id} 0"), "mode unknown");
    assert_eq!(server.zone(id), Some(grid));
}

/// Two story players lose their connection in a cutscene and come back while
/// their places are held. One's cutscene still runs: they are never among the
/// others, not for a moment. The other's ended meanwhile, which their game
/// never says: they are back with the others by themselves. And the wait for
/// that word undoes nothing that happens to other players during it.
#[test]
fn a_lost_connection_neither_exposes_a_running_scene_nor_keeps_an_ended_one() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let log = lines.clone();
    let server = rt
        .block_on(start(ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), ..Default::default() }, move |l| {
            log.lock().unwrap().push(l.to_string())
        }))
        .unwrap();
    let resources = Resources::start(&server, shipped(), Admins::default(), |_| {});
    let addr = server.addr.to_string();
    let join = |key: &Identity| {
        let c = Client::connect(&addr, "scene", Identity::from_pkcs8(key.pkcs8()).unwrap()).unwrap();
        until("joined", || c.view().id.is_some());
        c
    };
    let into_scene = |key: &Identity| {
        let c = join(key);
        let id = c.view().id.unwrap();
        c.emit("sixm:mode", vec![json!(true)]);
        c.emit("sixm:scene", vec![json!(true)]);
        until("alone", || server.zone(id) == Some(1000 + id));
        (c, id)
    };
    let (running, ended) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let (a, on) = into_scene(&running);
    let (b, over) = into_scene(&ended);
    // Five more who come back in the same way, each to something else.
    let keys: Vec<Identity> = (0..5).map(|_| Identity::generate().unwrap()).collect();
    let more: Vec<(Client, u32)> = keys.iter().map(into_scene).collect();
    let ids: Vec<u32> = more.iter().map(|m| m.1).collect();
    a.close_for_now();
    b.close_for_now();
    more.into_iter().for_each(|(c, _)| c.close_for_now());
    let seen = lines.lock().unwrap().len();
    let (a, b) = (join(&running), join(&ended));
    let mut more: Vec<Client> = keys.iter().map(join).collect();
    a.emit("sixm:mode", vec![json!(true)]);
    b.emit("sixm:mode", vec![json!(true)]);
    for c in &more {
        c.emit("sixm:mode", vec![json!(true)]);
        c.command("players");
    }
    for c in &more {
        until("waiting", || said(&c.events()).iter().any(|m| m.2.contains(" in: ")));
    }
    let grid = 0x5243_0001;
    // 0 goes to free roam, 1 is put on a race's grid, 2 is moved by an admin.
    more[0].emit("sixm:mode", vec![json!(false)]);
    until("free roam at once", || server.zone(ids[0]) == Some(0));
    assert!(server.handle().set_zone(ids[1], grid));
    resources.console(&format!("zone #{} 1", ids[2]));
    until("moved by an admin", || server.zone(ids[2]) == Some(1));
    // 3 leaves for good and is in a new cutscene; 4 is lost and back again.
    more.remove(3).close();
    until("left", || server.zone(ids[3]).is_none());
    let (again, same) = into_scene(&keys[3]);
    assert_eq!(same, ids[3]);
    more.remove(3).close_for_now();
    let back = join(&keys[4]);
    back.emit("sixm:mode", vec![json!(true)]);
    back.emit("sixm:scene", vec![json!(true)]);
    // The game sees its cutscene a little later.
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(server.zone(on), Some(1000 + on));
    a.emit("sixm:scene", vec![json!(true)]);
    let end = Instant::now() + Duration::from_secs(20);
    while server.zone(over) != Some(1) {
        assert!(Instant::now() < end, "still alone after a cutscene that is over");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Well past the wait: a cutscene that runs is never cut short.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(server.zone(on), Some(1000 + on));
    let want = [0, grid, 1, 1000 + ids[3], 1000 + ids[4]];
    assert_eq!(ids.iter().map(|&i| server.zone(i).unwrap()).collect::<Vec<_>>(), want);
    for id in [on, ids[4]] {
        let moved = format!("#{id} is in zone");
        assert!(!lines.lock().unwrap()[seen..].iter().any(|l| l.contains(&moved)), "moved during a cutscene");
    }
    drop((again, back, more));
    a.emit("sixm:scene", vec![json!(false)]);
    until("the cutscene is over", || server.zone(on) == Some(1));
}

#[test]
fn local_status_json_reports_roster_and_resource_state() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let admins = crate::Admins { keys: Admins::default(), file: "admins.txt".into() };
    let host = Resources::start(&server, shipped(), admins.keys.clone(), |_| {});
    let players = || {
        let line = crate::admin(&server, &admins, "players --json").unwrap();
        serde_json::from_str::<serde_json::Value>(&line).unwrap()
    };
    assert_eq!(players(), serde_json::json!({"sixm_status": 1, "players": []}));
    let client = Client::connect(&server.addr.to_string(), "river", Identity::generate().unwrap()).unwrap();
    let _ = wait(&client, 350);
    let status = players();
    let row = &status["players"][0];
    assert_eq!(row["name"], "river");
    assert_eq!(row["key"].as_str().unwrap().len(), 8);
    assert_eq!(row.as_object().unwrap().len(), 3);
    let chat = || {
        let line = host.console("resources --json");
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["sixm_status"], 1);
        value["resources"].as_array().unwrap().iter().find(|r| r["name"] == "chat").unwrap().clone()
    };
    assert_eq!(chat()["running"], true);
    assert!(chat()["kib"].is_number());
    host.console("stop chat");
    assert_eq!(chat()["running"], false);
    assert!(chat()["kib"].is_null());
    assert!(host.console("resources").contains("chat: stopped"));
}

/// A resource hears `player_died` and `player_respawned` with the documented
/// fields: the killer only when the game named another player who is in.
#[test]
fn resources_hear_deaths_and_respawns() {
    let root = std::env::temp_dir().join(format!("sixm-deaths-{}", std::process::id()));
    let dir = root.join("graves");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("resource.toml"), "server_scripts = [\"server.luau\"]\n").unwrap();
    let script = "on(\"player_died\", function(p, d)\n\
        net.emit(-1, \"graves:died\", {id = p.id, name = p.name, killer = d.killer, weapon = d.weapon})\nend)\n\
        on(\"player_respawned\", function(p)\n\
        net.emit(-1, \"graves:back\", {id = p.id, name = p.name})\nend)\n";
    std::fs::write(dir.join("server.luau"), script).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let options = ServerOptions { bind: "127.0.0.1:0".parse().unwrap(), max_players: 8, ..Default::default() };
    let server = rt.block_on(start(options, |_| {})).unwrap();
    let _r = Resources::start(&server, root.clone(), Admins::default(), |l| eprintln!("{l}"));
    let addr = server.addr.to_string();
    let a = Client::connect(&addr, "alice", Identity::generate().unwrap()).unwrap();
    let b = Client::connect(&addr, "bob", Identity::generate().unwrap()).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    while (a.view().players.len() < 1 || b.view().id.is_none()) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
    }
    let (ia, ib) = (a.view().id.unwrap(), b.view().id.unwrap());
    // The next script event called `name` that `a` hears (or 10 s).
    let next = |name: &str| {
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            let found = a.events().into_iter().find_map(|e| match e {
                Event::Script { name: n, args } if n == name => Some(args[0].clone()),
                _ => None,
            });
            if found.is_some() {
                return found;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    };
    b.died(Some(ia), 7);
    assert_eq!(next("graves:died"), Some(json!({"id": ib, "name": "bob", "killer": ia, "weapon": 7})));
    b.respawned();
    assert_eq!(next("graves:back"), Some(json!({"id": ib, "name": "bob"})));
    // Nobody named, themselves, or someone who isn't here: no killer.
    for who in [None, Some(ib), Some(999)] {
        b.died(who, 0);
        assert_eq!(next("graves:died"), Some(json!({"id": ib, "name": "bob", "weapon": 0})), "killer {who:?}");
        b.respawned();
        assert_eq!(next("graves:back"), Some(json!({"id": ib, "name": "bob"})), "killer {who:?}");
    }
    drop((a, b, server));
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn engine_follows_the_scripts_extensions() {
    let m = |server: &[&str], client: &[&str]| Manifest {
        server_scripts: server.iter().map(|s| s.to_string()).collect(),
        client_scripts: client.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    assert_eq!(engine_of(&m(&["server.luau"], &["client.luau"])).unwrap(), Engine::Luau);
    assert_eq!(engine_of(&m(&["server.js"], &["client.js"])).unwrap(), Engine::Js);
    // No scripts defaults to Luau.
    assert_eq!(engine_of(&m(&[], &[])).unwrap(), Engine::Luau);
    // A mix of languages in one resource is refused.
    assert!(engine_of(&m(&["server.js"], &["client.luau"])).is_err());
}
