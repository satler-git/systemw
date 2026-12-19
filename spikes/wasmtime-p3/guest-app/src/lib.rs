wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package spike:guest-app@0.1.0;

        world guest-app {
            import systemw:state/state@0.1.0;
            import systemw:alarm/alarm@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            import wasi:http/types@0.3.0;
            import wasi:http/client@0.3.0;
            export systemw:trigger/scheduled@0.1.0;
        }
    "#,
    world: "guest-app",
    with: {
        "systemw:state/state@0.1.0": generate,
        "systemw:alarm/alarm@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "systemw:trigger/scheduled@0.1.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/client@0.3.0": generate,
    },
});


async fn http_send(
    host: &str,
    path: &str,
    guest_auth: Option<&str>,
) -> Result<
    wasi::http::types::Response,
    wasi::http::types::ErrorCode,
> {
    let headers = wasi::http::types::Fields::new();
    headers
        .set("x-guest", &[b"yes".to_vec()])
        .expect("set x-guest header");
    if let Some(auth) = guest_auth {
        headers
            .set("authorization", &[auth.as_bytes().to_vec()])
            .expect("set guest authorization header");
    }
    let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
    drop(trailers_tx);
    let (request, _request_result) =
        wasi::http::types::Request::new(headers, None, trailers_rx, None);
    request
        .set_scheme(Some(&wasi::http::types::Scheme::Https))
        .expect("set scheme");
    request
        .set_authority(Some(host))
        .expect("set authority");
    request
        .set_path_with_query(Some(path))
        .expect("set path");
    wasi::http::client::send(request).await
}

struct Component;

impl exports::systemw::trigger::scheduled::Guest for Component {
    async fn handle(trigger: String) {
        wasi::logging::logging::log(
            wasi::logging::logging::Level::Info,
            "spike",
            &format!("scheduled trigger: {trigger}"),
        );

        match trigger.as_str() {
            "config" => {
                let value = wasi::config::store::get("prompt_name").ok().flatten();
                let bucket = wasi::keyvalue::store::open("default").expect("open kv");
                let bytes = value.unwrap_or_else(|| "<missing>".into()).into_bytes();
                bucket.set("config_value", &bytes).expect("set");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint after config");
            }
            "kv" => {
                let bucket = wasi::keyvalue::store::open("default").expect("open kv");
                bucket.set("counter", b"1").expect("set");
                let got = bucket.get("counter").expect("get");
                assert_eq!(got.as_deref(), Some(&b"1"[..]));
                crate::systemw::state::state::checkpoint().await.expect("checkpoint");
                bucket.set("after_checkpoint", b"2").expect("set");
            }
            "rollback" => {
                let bucket = wasi::keyvalue::store::open("default").expect("open kv");
                bucket.set("discard", b"x").expect("set");
                crate::systemw::state::state::rollback().expect("rollback");
                assert_eq!(bucket.get("discard").expect("get"), None);
                bucket.set("kept", b"ok").expect("set");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint after rollback");
            }
            "http" => {
                let bucket = wasi::keyvalue::store::open("default").expect("open kv");
                let response = http_send(
                    "api.example.test",
                    "/v1/data",
                    Some("Bearer guest-supplied"),
                )
                .await
                .expect("allowed HTTP request must succeed");
                let status = response.get_status_code().to_string();
                bucket.set("http_status", status.as_bytes()).expect("set status");
                drop(response);

                let blocked = http_send(
                    "blocked.example.test",
                    "/v1/secret",
                    Some("Bearer guest-supplied"),
                )
                .await;
                let err = match blocked {
                    Ok(_) => panic!("blocked host must be denied by host hook"),
                    Err(err) => format!("{err:?}"),
                };
                bucket.set("blocked_error", err.as_bytes()).expect("set blocked error");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint http");
            }
            "alarm" => {
                crate::systemw::alarm::alarm::set_alarm(42).expect("set alarm");
                assert_eq!(crate::systemw::alarm::alarm::get_alarm(), Some(42));
                crate::systemw::alarm::alarm::clear_alarm().expect("clear alarm");
            }
            "panic" => {
                let bucket = wasi::keyvalue::store::open("default").expect("open kv");
                bucket.set("uncommitted", b"must-vanish").expect("set");
                panic!("intentional trap for rollback test");
            }
            "loop" => {
                loop {
                    if crate::systemw::state::state::drain_requested() {
                        crate::systemw::state::state::checkpoint().await.expect("checkpoint");
                        return;
                    }
                    crate::systemw::state::state::checkpoint().await.expect("checkpoint");
                    // Yield through host calls until interrupted by the host.
                }
            }
            _ => {}
        }
    }
}

export!(Component);
