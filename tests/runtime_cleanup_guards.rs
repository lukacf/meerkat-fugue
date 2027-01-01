#[test]
fn fugue_does_not_reintroduce_manual_meta_console_facade() {
    let meta_runtime = include_str!("../src/meta_runtime.rs");
    let http = include_str!("../src/http.rs");
    for (file, source) in [("src/meta_runtime.rs", meta_runtime), ("src/http.rs", http)] {
        for banned in [
            "MetaConsoleAggregator::in_memory",
            "console_json_router_with_aggregator",
            "refresh_session_history",
            "console_history_refresh",
            "ConsoleRuntimeRegistration",
            "console_aggregator",
        ] {
            assert!(
                !source.contains(banned),
                "{file} must use Meta reference console/runtime flow, found {banned}"
            );
        }
    }
}

#[test]
fn runtime_edge_calls_are_bounded() {
    let meta_runtime = include_str!("../src/meta_runtime.rs");
    let tracker = include_str!("../src/tracker.rs");

    assert!(
        !meta_runtime.contains("reqwest::Client::new()"),
        "Fugue host self-calls must use a bounded reqwest client"
    );
    assert!(
        meta_runtime.contains("FUGUE_HOST_API_CONNECT_TIMEOUT")
            && meta_runtime.contains("FUGUE_HOST_API_REQUEST_TIMEOUT"),
        "Fugue host self-calls need explicit connect/request timeouts"
    );
    assert!(
        meta_runtime.contains("META_EVENT_QUERY_TIMEOUT")
            && meta_runtime.contains("tokio::time::timeout(\n            META_EVENT_QUERY_TIMEOUT"),
        "Meta event queries must be bounded so one stalled runtime read cannot freeze polling"
    );
    assert!(
        tracker.contains(".connect_timeout(Duration::from_millis(10_000))")
            && tracker.contains(".timeout(Duration::from_millis(30_000))"),
        "Linear polling must have explicit connect and request timeouts"
    );
}

#[test]
fn meerkat_dependency_train_is_exact_and_unmixed() {
    let cargo_toml = include_str!("../Cargo.toml");
    let pin = native_runtime_pin();
    let manifest: toml::Table = toml::from_str(cargo_toml).expect("valid package manifest");
    assert!(!manifest.contains_key("patch"));
    let mut names = std::collections::BTreeSet::new();
    for table in ["dependencies", "dev-dependencies"] {
        for (name, spec) in manifest[table].as_table().unwrap() {
            if !name.starts_with("meerkat") {
                continue;
            }
            names.insert(name.as_str());
            let version = match spec {
                toml::Value::String(version) => version.as_str(),
                toml::Value::Table(table) => {
                    for key in ["git", "path", "registry"] {
                        assert!(!table.contains_key(key), "{name} overrides crates.io");
                    }
                    table["version"].as_str().unwrap()
                }
                _ => panic!("invalid dependency specification for {name}"),
            };
            assert_eq!(version, format!("={}", pin.upstream_version));
        }
    }
    for required in ["meerkat", "meerkat-mob", "meerkat-meta"] {
        assert!(names.contains(required));
    }
}

#[derive(serde::Deserialize)]
struct NativeRuntimePin {
    upstream_version: String,
    repository: String,
    revision: String,
    mob_schema: u32,
    meta_version: String,
}

fn native_runtime_pin() -> NativeRuntimePin {
    let pin: NativeRuntimePin =
        serde_json::from_str(include_str!("../scripts/distribution/native-runtime.json"))
            .expect("valid native runtime pin");
    assert_eq!(pin.upstream_version, "0.9.43");
    assert_eq!(pin.meta_version, "0.9.43");
    assert_eq!(pin.mob_schema, 12);
    assert_eq!(pin.repository, "https://github.com/lukacf/meerkat");
    assert_eq!(pin.revision.len(), 40);
    assert!(pin.revision.bytes().all(|byte| byte.is_ascii_hexdigit()));
    pin
}

#[test]
fn linked_sqlite_uses_the_meerkat_lock_profile() {
    use meerkat_sqlite::{REQUIRED_LIBSQLITE3_FLAGS, SqliteLockProfile};

    assert_eq!(
        SqliteLockProfile::compiled(),
        SqliteLockProfile::REQUIRED,
        "build Fugue with LIBSQLITE3_FLAGS={REQUIRED_LIBSQLITE3_FLAGS}"
    );
    assert_eq!(SqliteLockProfile::effective(), SqliteLockProfile::REQUIRED);
}

#[test]
fn locked_native_graph_uses_one_official_release() {
    #[derive(serde::Deserialize)]
    struct Lock {
        package: Vec<Package>,
    }
    #[derive(serde::Deserialize)]
    struct Package {
        name: String,
        version: String,
        source: Option<String>,
        checksum: Option<String>,
    }
    let lock: Lock = toml::from_str(include_str!("../Cargo.lock")).expect("valid lockfile");
    let pin = native_runtime_pin();
    let mut count = 0;
    for package in lock.package.iter().filter(|p| {
        (p.name.starts_with("meerkat") || p.name.starts_with("meta-")) && p.name != "meerkat-fugue"
    }) {
        count += 1;
        assert_eq!(
            package.version, pin.upstream_version,
            "mixed native train: {}",
            package.name
        );
        assert_eq!(
            package.source.as_deref(),
            Some("registry+https://github.com/rust-lang/crates.io-index"),
            "{} must use the published package",
            package.name
        );
        assert!(
            package
                .checksum
                .as_ref()
                .is_some_and(|checksum| checksum.len() == 64)
        );
    }
    assert!(count > 0, "native dependency graph must not be empty");

    #[derive(serde::Deserialize)]
    struct CliPin {
        version: String,
        assets: std::collections::BTreeMap<String, String>,
    }
    let cli: CliPin = serde_json::from_str(include_str!("../scripts/distribution/rkat.json"))
        .expect("valid CLI release pin");
    assert_eq!(
        cli.version, "0.9.43",
        "bundled CLI must match the native train"
    );
    assert!(
        cli.assets.contains_key(&format!(
            "rkat-{}-x86_64-unknown-linux-gnu.tar.gz",
            cli.version
        )),
        "the release target must have a pinned CLI archive"
    );
    for (asset, checksum) in &cli.assets {
        assert!(asset.starts_with(&format!("rkat-{}-", cli.version)));
        assert_eq!(checksum.len(), 64, "invalid CLI checksum: {asset}");
        assert!(checksum.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
