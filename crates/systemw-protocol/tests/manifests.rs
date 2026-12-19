use systemw_protocol::manifest::ManifestError;
use systemw_protocol::{
    parse_app_manifest, parse_instance_manifest, validate_instance_against_app,
};

const APP_TOML: &str = r#"
[app]
id = "llm-router"
wasm = "dist/llm_router.wasm"
assets = "dist/assets"

[build]
command = "cargo component build --release"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://api.openai.com/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["api.openai.com"]
"#;

const INSTANCE_TOML: &str = r#"
[instance]
id = "mote-to-anki"
app = "llm-router"
consistency = "bounded-lease"

[config]
prompt_name = "mote_to_anki"

[secrets]
OPENAI_API_KEY = "openai-personal"

[capabilities]
http_outgoing = ["https://api.openai.com/v1/*"]

[triggers.http]
ingress = "local"
node_types = ["linux", "android"]

[triggers.scheduled.poll-emails]
cron = "*/5 * * * *"
timezone = "Asia/Tokyo"
node_types = ["linux", "android"]

[triggers.scheduled.reconcile]
cron = "0 3 * * *"
timezone = "Asia/Tokyo"
node_types = ["linux"]

[triggers.oneshot.reseed]
node_types = ["linux"]

[triggers.alarm]
node_types = ["linux"]

[ext.harmion]
read_kinds = ["mote"]
write_kinds = ["srs"]
"#;

#[test]
fn parses_the_documented_app_example() {
    let app = parse_app_manifest(APP_TOML).expect("valid app manifest");
    assert_eq!(app.app.id.as_str(), "llm-router");
    assert_eq!(app.config.required, ["prompt_name"]);
    assert_eq!(app.capabilities.http_outgoing, ["https://api.openai.com/*"]);
    assert_eq!(app.capabilities.secrets, ["OPENAI_API_KEY"]);
    assert_eq!(app.capabilities.secret_headers.len(), 1);
    assert_eq!(app.capabilities.secret_headers[0].header, "Authorization");
}

#[test]
fn parses_the_documented_instance_example_and_checks_against_app() {
    let app = parse_app_manifest(APP_TOML).unwrap();
    let instance = parse_instance_manifest(INSTANCE_TOML).expect("valid instance manifest");
    assert_eq!(instance.instance.id.as_str(), "mote-to-anki");
    assert_eq!(instance.triggers.scheduled.len(), 2);
    assert!(instance.triggers.scheduled.contains_key("poll-emails"));
    assert!(instance.triggers.http.is_some());
    assert!(instance.ext.contains_key("harmion"));
    validate_instance_against_app(&instance, &app).expect("instance fits app");
}

#[test]
fn simple_instance_is_valid_but_cannot_combine_other_triggers() {
    let simple = r#"
[instance]
id = "mote-listener"
app = "mote-subscriber"

[triggers.simple]
node_types = ["linux"]
"#;
    let manifest = parse_instance_manifest(simple).expect("simple alone is valid");
    assert!(manifest.triggers.simple.is_some());

    let combined = r#"
[instance]
id = "mote-listener"
app = "mote-subscriber"

[triggers.simple]
node_types = ["linux"]

[triggers.http]
ingress = "local"
"#;
    let err = parse_instance_manifest(combined).unwrap_err();
    match err {
        ManifestError::Validation(v) => assert_eq!(v.field, "triggers.simple"),
        other => panic!("expected validation error, got {other:?}"),
    }
}

#[test]
fn app_manifest_rejects_unsafe_or_inconsistent_fields() {
    let absolute = APP_TOML.replace("\"dist/llm_router.wasm\"", "\"/tmp/llm_router.wasm\"");
    let err = parse_app_manifest(&absolute).unwrap_err();
    assert!(err.to_string().contains("app.wasm"));

    let traversal = APP_TOML.replace("\"dist/assets\"", "\"../assets\"");
    assert!(parse_app_manifest(&traversal).is_err());

    let unknown_secret = APP_TOML.replace("secret = \"OPENAI_API_KEY\"", "secret = \"OTHER\"");
    assert!(parse_app_manifest(&unknown_secret).is_err());

    let uncovered_host =
        APP_TOML.replace("hosts = [\"api.openai.com\"]", "hosts = [\"evil.example\"]");
    let err = parse_app_manifest(&uncovered_host).unwrap_err();
    assert!(err.to_string().contains("hosts[0]"));

    let bad_header = APP_TOML.replace("header = \"Authorization\"", "header = \"Bad Header\"");
    assert!(parse_app_manifest(&bad_header).is_err());

    let template_injection = APP_TOML.replace(
        "template = \"Bearer {secret}\"",
        "template = \"Bearer {secret}\\r\\nX-Evil: 1\"",
    );
    assert!(parse_app_manifest(&template_injection).is_err());

    let http_external = APP_TOML.replace(
        "http_outgoing = [\"https://api.openai.com/*\"]",
        "http_outgoing = [\"http://api.openai.com/*\"]",
    );
    assert!(parse_app_manifest(&http_external).is_err());

    let wildcard_host = APP_TOML.replace(
        "http_outgoing = [\"https://api.openai.com/*\"]",
        "http_outgoing = [\"https://*.openai.com/*\"]",
    );
    assert!(parse_app_manifest(&wildcard_host).is_err());

    let unknown_field = format!("{APP_TOML}\nunknown_key = 1\n");
    assert!(parse_app_manifest(&unknown_field).is_err());

    let invalid_id = APP_TOML.replace("id = \"llm-router\"", "id = \"LLM_Router\"");
    assert!(parse_app_manifest(&invalid_id).is_err());
}

#[test]
fn instance_capability_override_must_be_narrower() {
    let app = parse_app_manifest(APP_TOML).unwrap();

    let broader = INSTANCE_TOML.replace("https://api.openai.com/v1/*", "https://api.openai.com/*");
    let instance = parse_instance_manifest(&broader).unwrap();
    // Same pattern is allowed (equal set is narrower-or-equal).
    validate_instance_against_app(&instance, &app).unwrap();

    let wider = INSTANCE_TOML.replace("https://api.openai.com/v1/*", "https://evil.example/v1/*");
    let instance = parse_instance_manifest(&wider).unwrap();
    let err = validate_instance_against_app(&instance, &app).unwrap_err();
    assert_eq!(err.field, "capabilities.http_outgoing[0]");

    let empty_override = INSTANCE_TOML.replace(
        "http_outgoing = [\"https://api.openai.com/v1/*\"]",
        "http_outgoing = []",
    );
    let instance = parse_instance_manifest(&empty_override).unwrap();
    // An explicit empty list denies all outgoing HTTP and is a valid narrowing.
    validate_instance_against_app(&instance, &app).unwrap();
    assert_eq!(
        instance.capabilities.http_outgoing,
        Some(Vec::new()),
        "explicit empty array must be distinguishable from omitted"
    );
}

#[test]
fn instance_requires_exact_app_contract_fields() {
    let app = parse_app_manifest(APP_TOML).unwrap();

    let missing_config = INSTANCE_TOML.replace("prompt_name = \"mote_to_anki\"", "");
    let instance = parse_instance_manifest(&missing_config).unwrap();
    let err = validate_instance_against_app(&instance, &app).unwrap_err();
    assert_eq!(err.field, "config.prompt_name");

    let missing_secret = INSTANCE_TOML.replace("OPENAI_API_KEY = \"openai-personal\"", "");
    let instance = parse_instance_manifest(&missing_secret).unwrap();
    let err = validate_instance_against_app(&instance, &app).unwrap_err();
    assert_eq!(err.field, "secrets.OPENAI_API_KEY");

    let extra_secret = INSTANCE_TOML.replace(
        "OPENAI_API_KEY = \"openai-personal\"",
        "OPENAI_API_KEY = \"openai-personal\"\nEXTRA = \"x\"",
    );
    let instance = parse_instance_manifest(&extra_secret).unwrap();
    let err = validate_instance_against_app(&instance, &app).unwrap_err();
    assert_eq!(err.field, "secrets.EXTRA");
}

#[test]
fn instance_trigger_validation() {
    let bad_cron = INSTANCE_TOML.replace("cron = \"*/5 * * * *\"", "cron = \"*/5 * *\"");
    let err = parse_instance_manifest(&bad_cron).unwrap_err();
    assert!(err.to_string().contains("poll-emails.cron"));

    let bad_timezone = INSTANCE_TOML.replace("Asia/Tokyo", "\"Bad Zone\"");
    let err = parse_instance_manifest(&bad_timezone).unwrap_err();
    assert!(err.to_string().contains("timezone"));

    let unknown_node_type = INSTANCE_TOML.replace("[\"linux\"]", "[\"macos\"]");
    assert!(matches!(
        parse_instance_manifest(&unknown_node_type),
        Err(ManifestError::Parse(_))
    ));

    let bad_trigger_name = INSTANCE_TOML.replace("reseed", "Bad_Name");
    let err = parse_instance_manifest(&bad_trigger_name).unwrap_err();
    assert!(err.to_string().contains("triggers.oneshot.Bad_Name"));

    let bad_ext_id = INSTANCE_TOML.replace("[ext.harmion]", "[ext.Bad_Ext]");
    let err = parse_instance_manifest(&bad_ext_id).unwrap_err();
    assert!(err.to_string().contains("ext.Bad_Ext"));

    let bad_ingress = INSTANCE_TOML.replace("ingress = \"local\"", "ingress = \"public\"");
    assert!(parse_instance_manifest(&bad_ingress).is_err());

    let bad_revision = INSTANCE_TOML.replace(
        "app = \"llm-router\"",
        "app = \"llm-router\"\napp_revision = \"has space\"",
    );
    assert!(parse_instance_manifest(&bad_revision).is_err());
}

#[test]
fn omitted_capabilities_override_inherits_app_value() {
    let instance = parse_instance_manifest(INSTANCE_TOML).unwrap();
    assert!(instance.capabilities.http_outgoing.is_some());
    let no_override = INSTANCE_TOML.replace(
        "[capabilities]\nhttp_outgoing = [\"https://api.openai.com/v1/*\"]\n",
        "",
    );
    let instance = parse_instance_manifest(&no_override).unwrap();
    assert_eq!(instance.capabilities.http_outgoing, None);
}

#[test]
fn schema_version_is_optional_but_unsupported_versions_are_rejected() {
    let v1_app = format!("schema_version = 1\n{APP_TOML}");
    assert!(parse_app_manifest(&v1_app).is_ok());
    let v2_app = format!("schema_version = 2\n{APP_TOML}");
    let err = parse_app_manifest(&v2_app).unwrap_err();
    assert!(err.to_string().contains("schema_version"));

    let v1_instance = format!("schema_version = 1\n{INSTANCE_TOML}");
    assert!(parse_instance_manifest(&v1_instance).is_ok());
    let v2_instance = format!("schema_version = 2\n{INSTANCE_TOML}");
    let err = parse_instance_manifest(&v2_instance).unwrap_err();
    assert!(err.to_string().contains("schema_version"));
}

#[test]
fn instance_must_reference_the_app_it_is_checked_against() {
    let app = parse_app_manifest(APP_TOML).unwrap();
    let mismatched = INSTANCE_TOML.replace("app = \"llm-router\"", "app = \"other-app\"");
    let instance = parse_instance_manifest(&mismatched).unwrap();
    let err = validate_instance_against_app(&instance, &app).unwrap_err();
    assert_eq!(err.field, "instance.app");
}

#[test]
fn app_revision_requires_a_canonical_content_digest() {
    let app = parse_app_manifest(APP_TOML).unwrap();
    let digest = format!("sha256:{}", "a".repeat(64));
    let pinned = INSTANCE_TOML.replace(
        "app = \"llm-router\"",
        &format!("app = \"llm-router\"\napp_revision = \"{digest}\""),
    );
    let instance = parse_instance_manifest(&pinned).unwrap();
    validate_instance_against_app(&instance, &app).unwrap();
    assert_eq!(
        instance.instance.app_revision.as_deref(),
        Some(digest.as_str())
    );

    for bad in ["sha256:abc", "md5:abc", "SHA256:aaaa"] {
        let invalid = INSTANCE_TOML.replace(
            "app = \"llm-router\"",
            &format!("app = \"llm-router\"\napp_revision = \"{bad}\""),
        );
        let err = parse_instance_manifest(&invalid).unwrap_err();
        assert!(
            err.to_string().contains("instance.app_revision"),
            "expected revision validation error for {bad}, got {err}"
        );
    }
}

#[test]
fn secret_header_rules_reject_reserved_duplicates_and_multiple_placeholders() {
    let reserved = APP_TOML.replace("header = \"Authorization\"", "header = \"Host\"");
    let err = parse_app_manifest(&reserved).unwrap_err();
    assert!(err.to_string().contains("secret_headers[0].header"));

    let twice = APP_TOML.replace(
        "template = \"Bearer {secret}\"",
        "template = \"Bearer {secret} {secret}\"",
    );
    let err = parse_app_manifest(&twice).unwrap_err();
    assert!(err.to_string().contains("secret_headers[0].template"));

    let duplicate_host = APP_TOML.replace(
        "hosts = [\"api.openai.com\"]",
        "hosts = [\"api.openai.com\", \"api.openai.com\"]",
    );
    let err = parse_app_manifest(&duplicate_host).unwrap_err();
    assert!(err.to_string().contains("secret_headers[0].hosts[1]"));

    let duplicate_rule = format!(
        "{APP_TOML}\n[[capabilities.secret_headers]]\nsecret = \"OPENAI_API_KEY\"\nheader = \"authorization\"\ntemplate = \"Key {{secret}}\"\nhosts = [\"api.openai.com\"]\n"
    );
    let err = parse_app_manifest(&duplicate_rule).unwrap_err();
    assert!(err.to_string().contains("secret_headers[1].hosts[0]"));

    // Different header on the same host is allowed.
    let different_header = format!(
        "{APP_TOML}\n[[capabilities.secret_headers]]\nsecret = \"OPENAI_API_KEY\"\nheader = \"X-Second\"\ntemplate = \"{{secret}}\"\nhosts = [\"api.openai.com\"]\n"
    );
    assert!(parse_app_manifest(&different_header).is_ok());
}

#[test]
fn cron_fields_validate_ranges_names_lists_ranges_and_steps() {
    for valid in [
        "0 0 * * *",
        "*/15 0-6 1,15 JAN-MAR MON-FRI",
        "0 0 1 JAN *",
        "5/10 1,2,3 1-31 * 0,7",
        "0 3 * * SUN",
    ] {
        let toml = INSTANCE_TOML.replace("*/5 * * * *", valid);
        assert!(
            parse_instance_manifest(&toml).is_ok(),
            "cron `{valid}` should be accepted"
        );
    }
    for bad in [
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * 32 * *",
        "* * * 13 *",
        "* * * * 8",
        "* * * * MONDAY",
        "*/0 * * * *",
        "5-1 * * * *",
        "* * * * 1#2",
        "* * * * ?",
        "0 0 * *",
        "* * * * * *",
        "1,,2 * * * *",
    ] {
        let toml = INSTANCE_TOML.replace("*/5 * * * *", bad);
        assert!(
            parse_instance_manifest(&toml).is_err(),
            "cron `{bad}` should be rejected"
        );
    }
}

#[test]
fn timezone_names_are_checked_against_the_iana_database() {
    let tokyo = INSTANCE_TOML.replace("Asia/Tokyo", "America/New_York");
    assert!(parse_instance_manifest(&tokyo).is_ok());
    let utc = INSTANCE_TOML.replace("Asia/Tokyo", "UTC");
    assert!(parse_instance_manifest(&utc).is_ok());
    let invalid = INSTANCE_TOML.replace("Asia/Tokyo", "Mars/Olympus");
    let err = parse_instance_manifest(&invalid).unwrap_err();
    assert!(err.to_string().contains("timezone"));
}

#[test]
fn url_pattern_paths_must_be_canonical() {
    for bad in [
        "https://api.openai.com/v1/../admin/*",
        "https://api.openai.com/%2e%2e/admin/*",
        "https://api.openai.com/v1//admin/*",
        "https://api.openai.com/v1\\\\admin/*",
    ] {
        let toml = INSTANCE_TOML.replace("https://api.openai.com/v1/*", bad);
        let err = parse_instance_manifest(&toml).unwrap_err();
        assert!(
            err.to_string().contains("capabilities.http_outgoing[0]"),
            "expected pattern error for {bad}, got {err}"
        );
    }
}
