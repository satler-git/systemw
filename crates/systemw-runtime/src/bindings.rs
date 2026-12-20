//! Wasmtime Component Model host bindings generated from `wit/`.
//!
//! All Wasmtime types stay private to this crate. Each trigger export gets its
//! own generated world because typed world bindings require every declared
//! export to exist; the shared host imports are provided by `base`.

#![allow(clippy::all)]

pub(crate) mod base {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-base {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
            }
        "#,
        world: "host-base",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
        },
    });
}

pub(crate) mod scheduled {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-scheduled {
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
        world: "host-scheduled",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
        },
        exports: { default: async | store },
    });
}

pub(crate) mod oneshot {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-oneshot {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
                export systemw:trigger/oneshot@0.1.0;
            }
        "#,
        world: "host-oneshot",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
        },
        exports: { default: async | store },
    });
}

pub(crate) mod simple {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-simple {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
                export systemw:trigger/simple@0.1.0;
            }
        "#,
        world: "host-simple",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
        },
        exports: { default: async | store },
    });
}

pub(crate) mod alarm {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-alarm {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
                export systemw:trigger/alarm@0.1.0;
            }
        "#,
        world: "host-alarm",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
        },
        exports: { default: async | store },
    });
}

pub(crate) mod http {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-http {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
                export wasi:http/handler@0.3.0;
            }
        "#,
        world: "host-http",
        with: {
            "wasi:keyvalue/store.bucket": crate::host::HostBucket,
            "wasi:http/types.fields": wasmtime_wasi_http::FieldMap,
            "wasi:http/types.request": wasmtime_wasi_http::p3::Request,
            "wasi:http/types.request-options": crate::host::RequestOptionsResource,
            "wasi:http/types.response": wasmtime_wasi_http::p3::Response,
        },
        exports: { default: async | store },
    });
}

#[cfg(feature = "ext-harmion")]
pub(crate) mod harmion_content {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-harmion-content {
                import harmion:content/content@0.1.0;
            }
        "#,
        world: "host-harmion-content",
    });
}

#[cfg(feature = "ext-harmion")]
pub(crate) mod harmion_subscribe {
    wasmtime::component::bindgen!({
        path: "../../wit",
        inline: r#"
            package systemw:host@0.1.0;

            world host-harmion-subscribe {
                export harmion:subscribe/trigger@0.1.0;
            }
        "#,
        world: "host-harmion-subscribe",
        exports: { default: async | store },
    });
}
