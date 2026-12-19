//! Resident (`simple`) acceptance guest.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:simple@0.1.0;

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
        let mut ticks: u64 = bucket
            .get("ticks")
            .ok()
            .flatten()
            .and_then(|b| String::from_utf8(b).ok())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        loop {
            if crate::systemw::state::state::drain_requested() {
                crate::systemw::state::state::checkpoint()
                    .await
                    .map_err(|e| format!("final checkpoint: {e:?}"))?;
                return Ok(());
            }
            ticks += 1;
            bucket
                .set("ticks", ticks.to_string().as_bytes())
                .map_err(|e| format!("set: {e:?}"))?;
            crate::systemw::state::state::checkpoint()
                .await
                .map_err(|e| format!("checkpoint: {e:?}"))?;
        }
    }
}

export!(Component);
