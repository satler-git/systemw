//! Verifies the SDK guest bindings and trigger attribute macros end to end.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:sdk-demo@0.1.0;

        world guest-sdk-demo {
            import systemw:state/state@0.1.0;
            import systemw:alarm/alarm@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            export systemw:trigger/scheduled@0.1.0;
            export systemw:trigger/oneshot@0.1.0;
            export systemw:trigger/alarm@0.1.0;
        }
    "#,
    world: "guest-sdk-demo",
    with: {
        "systemw:state/state@0.1.0": generate,
        "systemw:alarm/alarm@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "systemw:trigger/scheduled@0.1.0": generate,
        "systemw:trigger/oneshot@0.1.0": generate,
        "systemw:trigger/alarm@0.1.0": generate,
    },
});

use systemw_sdk::{alarm, oneshot, scheduled, set_json, wasm::WasmKv};

pub struct Component;

#[scheduled]
async fn on_scheduled(trigger: String) {
    let mut kv = WasmKv::open_default().expect("open kv");
    set_json(&mut kv, "sdk_scheduled", &trigger).expect("set scheduled");
    systemw_sdk::wasm::checkpoint().await.expect("checkpoint");
}

#[oneshot]
async fn on_oneshot(trigger: String) {
    let mut kv = WasmKv::open_default().expect("open kv");
    set_json(&mut kv, "sdk_oneshot", &trigger).expect("set oneshot");
    systemw_sdk::wasm::checkpoint().await.expect("checkpoint");
}

#[alarm]
async fn on_alarm(at: u64) {
    let mut kv = WasmKv::open_default().expect("open kv");
    set_json(&mut kv, "sdk_alarm", &at).expect("set alarm");
    systemw_sdk::wasm::checkpoint().await.expect("checkpoint");
}

export!(Component);
