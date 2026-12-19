wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package spike:guest-simple@0.1.0;

        world guest-simple {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            export systemw:trigger/simple@0.1.0;
        }
    "#,
    world: "guest-simple",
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
        loop {
            if systemw::state::state::drain_requested() {
                crate::systemw::state::state::checkpoint()
                    .await
                    .map_err(|e| format!("checkpoint: {e:?}"))?;
                return Ok(());
            }
            bucket
                .set("ticks", b"1")
                .map_err(|e| format!("set: {e:?}"))?;
            crate::systemw::state::state::checkpoint()
                .await
                .map_err(|e| format!("checkpoint: {e:?}"))?;
            // The host will interrupt this loop via epoch interruption once the
            // simple instance is drained.
        }
    }
}

export!(Component);
