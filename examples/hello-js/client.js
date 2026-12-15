// Opens a one-row menu when the resource starts; says hello when the row is
// chosen. The sixm menu (ui.page) is there only when a build draws it.
on("resource_started", () => {
    if (typeof ui.page === "function") {
        ui.page({ title: "Greeting", rows: [{ id: "hello", label: "Say hello here" }] });
    }
});

on("menu_select", (row) => {
    if (row === "hello") {
        ui.notify("Hello from this screen");
    }
});
