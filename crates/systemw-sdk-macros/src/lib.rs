//! Attribute macros for `systemw-sdk` guest trigger handlers.
//!
//! Each attribute keeps the annotated async function and additionally
//! implements the matching `wit-bindgen` guest export trait for the component
//! type (`crate::Component` by default, or `component = path::To::Type`).
//! Generated bindings are expected at the crate root (`crate::exports`,
//! `crate::wasi`) as produced by `wit_bindgen::generate!` / `export!`.
//!
//! ```ignore
//! #[systemw_sdk::scheduled(component = crate::Component)]
//! async fn poll(trigger: String) {
//!     // ...
//! }
//! ```

use proc_macro::TokenStream;
use quote::quote;
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::{ItemFn, Meta, Token};

fn component_type(attr: TokenStream) -> syn::Result<syn::Path> {
    let parser = Punctuated::<Meta, Token![,]>::parse_terminated;
    let metas = parser.parse(attr)?;
    for meta in metas {
        if let Meta::NameValue(name_value) = meta
            && name_value.path.is_ident("component")
            && let syn::Expr::Path(expr) = name_value.value
        {
            return Ok(expr.path);
        }
    }
    Ok(syn::parse_quote!(crate::Component))
}

fn expand(attr: TokenStream, item: TokenStream, kind: &str) -> TokenStream {
    let component = match component_type(attr) {
        Ok(component) => component,
        Err(err) => return err.to_compile_error().into(),
    };
    let function: ItemFn = match syn::parse(item) {
        Ok(function) => function,
        Err(err) => return err.to_compile_error().into(),
    };
    if function.sig.asyncness.is_none() {
        return syn::Error::new_spanned(
            &function.sig,
            "systemw trigger handlers must be `async fn`",
        )
        .to_compile_error()
        .into();
    }
    let name = &function.sig.ident;
    let generated = match kind {
        "scheduled" => quote! {
            impl crate::exports::systemw::trigger::scheduled::Guest for #component {
                async fn handle(trigger: String) {
                    #name(trigger).await;
                }
            }
        },
        "oneshot" => quote! {
            impl crate::exports::systemw::trigger::oneshot::Guest for #component {
                async fn handle(trigger: String) {
                    #name(trigger).await;
                }
            }
        },
        "alarm" => quote! {
            impl crate::exports::systemw::trigger::alarm::Guest for #component {
                async fn handle(at: u64) {
                    #name(at).await;
                }
            }
        },
        "simple" => quote! {
            impl crate::exports::systemw::trigger::simple::Guest for #component {
                async fn run() -> Result<(), String> {
                    #name().await
                }
            }
        },
        "http" => quote! {
            impl crate::exports::wasi::http::handler::Guest for #component {
                async fn handle(
                    request: crate::wasi::http::types::Request,
                ) -> Result<crate::wasi::http::types::Response, crate::wasi::http::types::ErrorCode> {
                    #name(request).await
                }
            }
        },
        _ => unreachable!(),
    };
    quote! { #function #generated }.into()
}

/// Registers an async handler as `systemw:trigger/scheduled`.
#[proc_macro_attribute]
pub fn scheduled(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(attr, item, "scheduled")
}

/// Registers an async handler as `systemw:trigger/oneshot`.
#[proc_macro_attribute]
pub fn oneshot(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(attr, item, "oneshot")
}

/// Registers an async handler as `systemw:trigger/simple`.
#[proc_macro_attribute]
pub fn simple(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(attr, item, "simple")
}

/// Registers an async handler as `systemw:trigger/alarm`.
#[proc_macro_attribute]
pub fn alarm(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(attr, item, "alarm")
}

/// Registers an async handler as `wasi:http/handler`.
#[proc_macro_attribute]
pub fn http(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(attr, item, "http")
}
