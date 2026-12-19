//! Acceptance guest used by the Phase 1 runtime and node tests.
//! Not part of the host workspace; build with:
//!   nix develop --command cargo build --release --target wasm32-wasip3

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:acceptance@0.1.0;

        world guest-acceptance {
            import systemw:state/state@0.1.0;
            import systemw:alarm/alarm@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            import wasi:http/types@0.3.0;
            import wasi:http/client@0.3.0;
            export systemw:trigger/scheduled@0.1.0;
            export systemw:trigger/oneshot@0.1.0;
            export systemw:trigger/alarm@0.1.0;
            export wasi:http/handler@0.3.0;
        }
    "#,
    world: "guest-acceptance",
    with: {
        "systemw:state/state@0.1.0": generate,
        "systemw:alarm/alarm@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:http/client@0.3.0": generate,
        "systemw:trigger/scheduled@0.1.0": generate,
        "systemw:trigger/oneshot@0.1.0": generate,
        "systemw:trigger/alarm@0.1.0": generate,
        "wasi:http/handler@0.3.0": generate,
    },
});

use wasi::keyvalue::store;

fn open_kv() -> store::Bucket {
    store::open("default").expect("open default bucket")
}

fn log(msg: &str) {
    wasi::logging::logging::log(wasi::logging::logging::Level::Info, "acceptance", msg);
}

async fn send_http(
    host: &str,
    path: &str,
    guest_auth: Option<&str>,
) -> Result<(u16, Vec<u8>), String> {
    let headers = wasi::http::types::Fields::new();
    headers
        .set("x-guest", &[b"yes".to_vec()])
        .map_err(|e| format!("set header: {e:?}"))?;
    if let Some(auth) = guest_auth {
        headers
            .set("authorization", &[auth.as_bytes().to_vec()])
            .map_err(|e| format!("set auth: {e:?}"))?;
    }
    let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
    drop(trailers_tx);
    let (request, _request_result) =
        wasi::http::types::Request::new(headers, None, trailers_rx, None);
    let scheme = if host.ends_with(".systemw.internal") {
        wasi::http::types::Scheme::Http
    } else {
        wasi::http::types::Scheme::Https
    };
    request
        .set_scheme(Some(&scheme))
        .map_err(|e| format!("set scheme: {e:?}"))?;
    request
        .set_authority(Some(host))
        .map_err(|e| format!("set authority: {e:?}"))?;
    request
        .set_path_with_query(Some(path))
        .map_err(|e| format!("set path: {e:?}"))?;
    match wasi::http::client::send(request).await {
        Ok(response) => {
            let status = response.get_status_code();
            let (result_tx, result_rx) = wit_future::new(|| Ok(()));
            let (body, _trailers_rx) =
                wasi::http::types::Response::consume_body(response, result_rx);
            let bytes = body.collect().await;
            drop(result_tx);
            Ok((status, bytes))
        }
        Err(err) => Err(format!("{err:?}")),
    }
}

struct Component;

impl exports::systemw::trigger::scheduled::Guest for Component {
    async fn handle(trigger: String) {
        log(&format!("scheduled:{trigger}"));
        let bucket = open_kv();
        match trigger.as_str() {
            "poll" => {
                let prompt = wasi::config::store::get("prompt_name")
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "<missing>".to_owned());
                bucket
                    .set("schedule_prompt", prompt.as_bytes())
                    .expect("set prompt");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint");
                log("poll completed");
            }
            "kv" => {
                bucket.set("counter", b"1").expect("set counter");
                assert_eq!(bucket.get("counter").expect("get"), Some(b"1".to_vec()));
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint");
                bucket.set("after_checkpoint", b"2").expect("set after");
                log("kv completed");
            }
            "rollback" => {
                bucket.set("discard", b"x").expect("set discard");
                crate::systemw::state::state::rollback().expect("rollback");
                assert_eq!(bucket.get("discard").expect("get discard"), None);
                bucket.set("kept", b"ok").expect("set kept");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint after rollback");
            }
            "panic" => {
                bucket.set("uncommitted", b"must-vanish").expect("set");
                panic!("intentional trap");
            }
            "alarm" => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros() as u64;
                let at = now + 5_000_000;
                crate::systemw::alarm::alarm::set_alarm(at).expect("set alarm");
                assert_eq!(crate::systemw::alarm::alarm::get_alarm(), Some(at));
                bucket
                    .set("alarm_set", at.to_string().as_bytes())
                    .expect("set alarm key");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint alarm");
            }
            "http_ok" => {
                let status = send_http(
                    "api.example.test",
                    "/v1/data",
                    Some("Bearer guest-supplied"),
                )
                .await;
                bucket
                    .set(
                        "http_status",
                        match &status {
                            Ok((code, _)) => format!("{code}"),
                            Err(err) => format!("err:{err}"),
                        }
                        .as_bytes(),
                    )
                    .expect("set http status");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint http_ok");
            }
            "http-blocked" => {
                let result = send_http(
                    "blocked.example.test",
                    "/v1/secret",
                    Some("Bearer guest-supplied"),
                )
                .await;
                let text = match result {
                    Ok((code, _)) => format!("unexpected:{code}"),
                    Err(err) => err,
                };
                bucket
                    .set("http-blocked", text.as_bytes())
                    .expect("set http blocked");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint http-blocked");
            }
            "http_ssrf" => {
                let result = send_http("127.0.0.1", "/admin", None).await;
                let text = match result {
                    Ok((code, _)) => format!("unexpected:{code}"),
                    Err(err) => err,
                };
                bucket.set("http_ssrf", text.as_bytes()).expect("set ssrf");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint http_ssrf");
            }
            "spin" => loop {
                std::hint::spin_loop();
            },
            _ => {}
        }
    }
}

impl exports::systemw::trigger::oneshot::Guest for Component {
    async fn handle(trigger: String) {
        log(&format!("oneshot:{trigger}"));
        let bucket = open_kv();
        match trigger.as_str() {
            "seed" => {
                let prompt = wasi::config::store::get("prompt_name")
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "<missing>".to_owned());
                bucket
                    .set("seed_prompt", prompt.as_bytes())
                    .expect("set seed");
                let prev = bucket
                    .get("seed_count")
                    .expect("get count")
                    .and_then(|b| String::from_utf8(b).ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                bucket
                    .set("seed_count", (prev + 1).to_string().as_bytes())
                    .expect("set count");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint seed");
            }
            "internal-http" => {
                let result = send_http(
                    "llm-gateway.systemw.internal",
                    "/v1/route?x=1",
                    Some("Bearer from-caller"),
                )
                .await;
                let text = match result {
                    Ok((code, bytes)) => {
                        format!("{code}:{}", String::from_utf8_lossy(&bytes))
                    }
                    Err(err) => format!("err:{err}"),
                };
                bucket
                    .set("internal_status", text.as_bytes())
                    .expect("set internal status");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint internal-http");
            }
            "rollback" => {
                bucket.set("oneshot_discard", b"x").expect("set");
                crate::systemw::state::state::rollback().expect("rollback");
                bucket.set("oneshot_kept", b"ok").expect("set");
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint");
            }
            "panic" => {
                bucket.set("oneshot_uncommitted", b"x").expect("set");
                panic!("intentional oneshot trap");
            }
            "http-live" => {
                match send_http("httpbin.org", "/bearer", Some("Bearer guest-supplied")).await {
                    Ok((code, body)) => {
                        let text = String::from_utf8_lossy(&body);
                        bucket
                            .set("http_live_status", code.to_string().as_bytes())
                            .expect("set status");
                        bucket
                            .set(
                                "http_live_authenticated",
                                if text.contains("\"authenticated\": true") {
                                    b"true"
                                } else {
                                    b"false"
                                },
                            )
                            .expect("set authenticated");
                        bucket
                            .set(
                                "http_live_guest_echo",
                                if text.contains("guest-supplied") {
                                    b"true"
                                } else {
                                    b"false"
                                },
                            )
                            .expect("set guest echo");
                    }
                    Err(err) => {
                        bucket
                            .set("http_live_error", err.as_bytes())
                            .expect("set error");
                    }
                }
                crate::systemw::state::state::checkpoint()
                    .await
                    .expect("checkpoint http-live");
            }
            _ => {}
        }
    }
}

impl exports::systemw::trigger::alarm::Guest for Component {
    async fn handle(at: u64) {
        log(&format!("alarm:{at}"));
        let bucket = open_kv();
        bucket
            .set("alarm_fired", at.to_string().as_bytes())
            .expect("set alarm fired");
        crate::systemw::state::state::checkpoint()
            .await
            .expect("checkpoint alarm fired");
    }
}

impl exports::wasi::http::handler::Guest for Component {
    async fn handle(
        request: wasi::http::types::Request,
    ) -> Result<wasi::http::types::Response, wasi::http::types::ErrorCode> {
        let method = format!("{:?}", request.get_method());
        let path = request
            .get_path_with_query()
            .unwrap_or_else(|| "/".to_owned());
        log(&format!("http handler {method} {path}"));
        let bucket = open_kv();
        let hits = bucket
            .get("http_hits")
            .ok()
            .flatten()
            .and_then(|b| String::from_utf8(b).ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        bucket
            .set("http_hits", hits.to_string().as_bytes())
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".to_owned())))?;
        bucket
            .set("http_last_path", path.as_bytes())
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".to_owned())))?;
        drop(request);
        let response_headers = wasi::http::types::Fields::new();
        response_headers
            .set("x-echo-path", &[path.into_bytes()])
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("header".to_owned())))?;
        response_headers
            .set("x-echo-method", &[method.into_bytes()])
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("header".to_owned())))?;
        let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
        drop(trailers_tx);
        let (response, _response_result) =
            wasi::http::types::Response::new(response_headers, None, trailers_rx);
        Ok(response)
    }
}

export!(Component);
