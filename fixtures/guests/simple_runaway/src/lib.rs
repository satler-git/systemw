//! Resident guest that ignores drain requests (used to test forced stop).

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:simple-runaway@0.1.0;

        world guest-simple-runaway {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            export systemw:trigger/simple@0.1.0;
        }
    "#,
    world: "guest-simple-runaway",
    with: {
        "systemw:state/state@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "systemw:trigger/simple@0.1.0": generate,
    },
});

struct Component;

impl exports::systemw::trigger::simple::Guest for Component {
    async fn run() -> Result<(), String> {
        let bucket = wasi::keyvalue::store::open("default").map_err(|e| format!("open: {e:?}"))?;
        bucket.set("started", b"1").map_err(|e| format!("set: {e:?}"))?;
        crate::systemw::state::state::checkpoint()
            .await
            .map_err(|e| format!("checkpoint: {e:?}"))?;
        loop {
            // Deliberately ignore drain_requested() and keep running.
            std::hint::spin_loop();
        }
    }
}

export!(Component);
