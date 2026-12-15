//! The JavaScript hello example, run through a JS [`Vm`] with small
//! fixtures, the way `example_resources.rs` does it for Luau. Proves a `.js`
//! resource loads and runs with the common built-ins and the host API shape.

use std::cell::RefCell;
use std::rc::Rc;

use serde_json::json;
use sixm_script::{Engine, Limits, Vm};

/// Loads `examples/hello-js`'s `server.js` or `client.js` into a JS VM with
/// the host functions it needs stubbed in JavaScript, and returns the VM plus
/// its captured `print` output.
fn start(client: bool) -> (Vm, Rc<RefCell<Vec<String>>>) {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/hello-js");
    let source = std::fs::read_to_string(dir.join("resource.toml")).unwrap();
    let manifest: toml::Value = toml::from_str(&source).unwrap();
    let (side, file, limits) = if client {
        ("client_scripts", "client.js", Limits::CLIENT)
    } else {
        ("server_scripts", "server.js", Limits::SERVER)
    };
    let printed = Rc::new(RefCell::new(Vec::new()));
    let p = printed.clone();
    let vm = Vm::with_engine("hello-js", Engine::Js, limits, move |l| p.borrow_mut().push(l)).unwrap();
    vm.load(
        "fixtures",
        if client {
            r#"globalThis.msg = "";
               globalThis.ui = { page: p => { globalThis.page = p; return true; },
                                 notify: s => { globalThis.msg = s; } };"#
        } else {
            r#"globalThis.msg = "";
               globalThis.player = id => ({ id, zone: 0, key: "test" });
               globalThis.notice = (id, s) => { globalThis.msg = s; };"#
        },
    )
    .unwrap();
    let files = manifest[side].as_array().unwrap();
    assert_eq!(files[0].as_str().unwrap(), file);
    vm.load(file, &std::fs::read_to_string(dir.join(file)).unwrap()).unwrap();
    assert!(vm.fire("resource_started", &[json!("hello-js")]).is_empty());
    (vm, printed)
}

#[test]
fn a_js_server_resource_greets() {
    let (vm, printed) = start(false);
    assert_eq!(vm.command_info("demohello").unwrap().help, "Get a greeting");
    // From the console (id 0): a printed greeting.
    vm.command("demohello", 0, &[], "demohello").unwrap().unwrap();
    assert_eq!(*printed.borrow(), vec!["[hello-js] Hello from the server".to_string()]);
    // From a player in the open zone: a notice.
    vm.command("demohello", 1, &[], "demohello").unwrap().unwrap();
    assert_eq!(vm.eval("globalThis.msg").unwrap(), json!("Hello from the server"));
}

#[test]
fn a_js_client_resource_opens_a_menu() {
    let (vm, _) = start(true);
    assert_eq!(vm.eval("globalThis.page.rows[0].id").unwrap(), json!("hello"));
    assert!(vm.fire("menu_select", &[json!("hello")]).is_empty());
    assert_eq!(vm.eval("globalThis.msg").unwrap(), json!("Hello from this screen"));
}
