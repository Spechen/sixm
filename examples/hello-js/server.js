// The same greeting as examples/hello, written in JavaScript. A resource is
// all one engine, chosen from its scripts' extensions (.js here).
register_command("demohello", (id, args, raw) => {
    if (id === 0) {
        print("Hello from the server");
        return;
    }
    const p = player(id);
    if (p && p.zone === 0) {
        notice(id, "Hello from the server");
    }
}, { help: "Get a greeting" });
