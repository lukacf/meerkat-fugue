//! Native rkat account discovery and login transport. Fugue never persists AI secrets.
mod copilot;
use super::connections::{ModelProvider, Secret};
use anyhow::{Context, Result, bail};
use meerkat_core::{
    AuthBindingRef, BindingId, BindingOrigin, Config, Provider, RealmConfigSection,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, sync::Mutex};

#[derive(Default, Deserialize, Serialize)]
struct HostConnections {
    #[serde(default)]
    realm: BTreeMap<String, RealmConfigSection>,
}

/// Keep native admission across the conflict check and write. An rkat login
/// in a different process must never turn a missing route into an overwrite.
async fn update_global_routes(
    path: &Path,
    additions: impl FnOnce(Option<&RealmConfigSection>) -> Result<RealmConfigSection>,
) -> Result<Config> {
    let store = Arc::new(meerkat_core::FileConfigStore::new(
        path.to_path_buf(),
        meerkat_models::canonical(),
    ));
    let runtime = meerkat_core::ConfigRuntime::new(
        store,
        path.parent()
            .context("Config document has no parent")?
            .join("config_state.json"),
    );
    let guard = meerkat_core::AdmissionGuard::try_acquire(runtime.admission_fences())
        .map_err(|_| anyhow::anyhow!("Cannot lock rkat account configuration. Retry shortly."))?;
    let snapshot = runtime
        .get()
        .await
        .map_err(|_| anyhow::anyhow!("Could not read rkat account configuration"))?;
    let section = additions(snapshot.config.realm.get("global"))?;
    if section == RealmConfigSection::default() {
        return Ok(snapshot.config);
    }
    let patch = HostConnections {
        realm: BTreeMap::from([("global".into(), section)]),
    };
    let updated = runtime
        .patch_under(
            &guard,
            meerkat_core::ConfigDelta(serde_json::to_value(patch)?),
            Some(snapshot.generation),
        )
        .await
        .map_err(|_| anyhow::anyhow!("Could not register the account in rkat configuration"))?;
    Ok(updated.config)
}

#[derive(Debug, Serialize)]
pub struct Account {
    pub auth_binding: AuthBindingRef,
    pub provider: ModelProvider,
    pub name: String,
    pub method: String,
}

pub async fn accounts() -> Result<Vec<Account>> {
    let path = Config::global_config_path().context("Cannot find rkat's user configuration")?;
    accounts_at(&path).await
}

async fn accounts_at(path: &Path) -> Result<Vec<Account>> {
    let host: HostConnections = match tokio::fs::read_to_string(path).await {
        Ok(contents) => toml::from_str(&contents)
            .map_err(|_| anyhow::anyhow!("Could not read rkat account configuration"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => HostConnections::default(),
        Err(_) => bail!("Could not read rkat account configuration"),
    };
    let config = Config {
        realm: host.realm,
        ..Config::default()
    };
    let Some(global) = config.realm.get("global") else {
        return Ok(Vec::new());
    };
    // Meerkat expands a configured Copilot account into its provider routes.
    // Never infer account names from environment variables or read tokens.
    const INVALID: &str =
        "An rkat account needs configuration repair. Run rkat auth bindings to inspect it.";
    let realm = meerkat_core::RealmConnectionSet::from_config("global", global)
        .map_err(|_| anyhow::anyhow!(INVALID))?;
    let mut accounts = Vec::with_capacity(realm.bindings.len());
    for id in realm.bindings.keys() {
        let reference = AuthBindingRef {
            realm: realm.realm_id.clone(),
            binding: BindingId::parse(id).map_err(|_| anyhow::anyhow!(INVALID))?,
            profile: None,
            origin: BindingOrigin::Configured,
        };
        let target = meerkat_core::resolve_explicit_auth_binding_target(&config, &reference)
            .map_err(|_| anyhow::anyhow!(INVALID))?;
        let provider = match target.backend.provider {
            Provider::OpenAI => ModelProvider::Openai,
            Provider::Anthropic => ModelProvider::Anthropic,
            Provider::Gemini => ModelProvider::Gemini,
            Provider::SelfHosted | Provider::Other => continue,
        };
        accounts.push(Account {
            auth_binding: target.auth_binding,
            provider,
            name: target.auth_profile.id,
            method: target.auth_profile.auth_method,
        });
    }
    Ok(accounts)
}

impl ModelProvider {
    pub fn name(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }
    }

    fn api_key_route(self) -> (&'static str, &'static str) {
        use meerkat_core::provider_matrix::{
            AnthropicAuthMethod, AnthropicBackendKind, GoogleAuthMethod, GoogleBackendKind,
            OpenAiAuthMethod, OpenAiBackendKind,
        };
        match self {
            Self::Openai => (
                OpenAiBackendKind::OpenAiApi.as_str(),
                OpenAiAuthMethod::ApiKey.as_str(),
            ),
            Self::Anthropic => (
                AnthropicBackendKind::AnthropicApi.as_str(),
                AnthropicAuthMethod::ApiKey.as_str(),
            ),
            Self::Gemini => (
                GoogleBackendKind::GoogleGenAi.as_str(),
                GoogleAuthMethod::ApiKey.as_str(),
            ),
        }
    }
}

/// Non-interactive rkat login only stores the secret. Register the matching
/// non-secret route in its owning global document using Meerkat's config store.
/// Never replace an existing OAuth, custom backend, or shared credential route.
async fn ensure_api_key_binding(path: &Path, provider: ModelProvider) -> Result<()> {
    update_global_routes(path, |existing| missing_api_key_route(existing, provider)).await?;
    Ok(())
}

fn missing_api_key_route(
    existing: Option<&RealmConfigSection>,
    provider: ModelProvider,
) -> Result<RealmConfigSection> {
    use meerkat_core::{
        AuthProfileConfig, BackendProfileConfig, CredentialSourceSpec, ProviderBindingConfig,
    };
    let id = format!("default_{}", provider.name());
    let (backend_kind, auth_method) = provider.api_key_route();
    let backend = BackendProfileConfig {
        provider: provider.name().into(),
        backend_kind: backend_kind.into(),
        base_url: None,
        options: serde_json::Value::Null,
        server: None,
    };
    let auth = AuthProfileConfig {
        provider: provider.name().into(),
        auth_method: auth_method.into(),
        source: CredentialSourceSpec::ManagedStore,
        constraints: Default::default(),
        metadata_defaults: Default::default(),
    };
    let binding = ProviderBindingConfig {
        backend_profile: id.clone(),
        auth_profile: id.clone(),
        credential_account: None,
        default_model: None,
        policy: Default::default(),
        provider_default: false,
    };
    if let Some(global) = existing {
        if global
            .backend
            .get(&id)
            .is_some_and(|value| value != &backend)
            || global.auth.get(&id).is_some_and(|value| value != &auth)
            || global
                .binding
                .get(&id)
                .is_some_and(|value| value != &binding)
        {
            bail!(
                "The default rkat account already uses another configuration. Select that account or configure a separate API-key account with rkat."
            );
        }
        if global.backend.contains_key(&id)
            && global.auth.contains_key(&id)
            && global.binding.contains_key(&id)
        {
            return Ok(RealmConfigSection::default());
        }
    }
    Ok(RealmConfigSection {
        backend: BTreeMap::from([(id.clone(), backend)]),
        auth: BTreeMap::from([(id.clone(), auth)]),
        binding: BTreeMap::from([(id, binding)]),
        ..Default::default()
    })
}

/// Secret travels through stdin only. The native CLI chooses storage and writes
/// its token store; nothing is copied to Fugue's connection file.
pub async fn provision_key(
    provider: ModelProvider,
    key: &Secret,
    directory: &Path,
) -> Result<AuthBindingRef> {
    key.validate()?;
    let path = Config::global_config_path().context("Cannot find rkat's user configuration")?;
    ensure_api_key_binding(&path, provider).await?;
    let mut child = tokio::process::Command::new("rkat")
        .args([
            "auth",
            "login",
            provider.name(),
            "--non-interactive",
            "--realm",
            "global",
        ])
        .current_dir(directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("Install rkat to connect AI accounts")?;
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        let mut input = child
            .stdin
            .take()
            .context("Could not open rkat credential input")?;
        input.write_all(key.expose().as_bytes()).await?;
        input.shutdown().await?;
        drop(input);
        child.wait().await.map_err(anyhow::Error::from)
    })
    .await
    .context(
        "rkat did not finish saving the account; inspect rkat auth bindings before retrying",
    )??;
    if !result.success() {
        bail!(
            "rkat could not save this account. Check the installed rkat version and credential-store access."
        );
    }
    let binding = format!("default_{}", provider.name());
    accounts().await?.into_iter().find(|account| account.provider == provider && account.auth_binding.binding.as_str() == binding)
        .map(|account| account.auth_binding).context("rkat saved the credential but its account could not be loaded. Refresh the account list.")
}

#[derive(Clone, Default, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum LoginStatus {
    #[default]
    Idle,
    Waiting,
    Device {
        verification_uri: String,
        user_code: String,
    },
    Complete,
    CopilotComplete,
    Failed {
        error: &'static str,
    },
    Cancelled,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoginProvider {
    Openai,
    Anthropic,
    Gemini,
    Copilot,
}

#[derive(Default)]
pub struct Login {
    status: Arc<Mutex<LoginStatus>>,
    operation: Mutex<Option<tokio::task::JoinHandle<()>>>,
    cancel: Mutex<Option<tokio_util::sync::CancellationToken>>,
}

impl Login {
    pub async fn status(&self) -> LoginStatus {
        self.status.lock().await.clone()
    }
    pub async fn start(&self, provider: LoginProvider, directory: &Path) -> Result<()> {
        let mut operation = self.operation.lock().await;
        if operation.as_ref().is_some_and(|task| !task.is_finished()) {
            bail!("An rkat sign-in is already waiting. Complete or cancel it first.");
        }
        if matches!(provider, LoginProvider::Copilot) {
            *self.status.lock().await = LoginStatus::Waiting;
            let status = Arc::clone(&self.status);
            let cancel = tokio_util::sync::CancellationToken::new();
            *self.cancel.lock().await = Some(cancel.clone());
            *operation = Some(tokio::spawn(async move {
                if copilot::login(&status, &cancel).await.is_err() {
                    *status.lock().await = LoginStatus::Failed {
                        error: "GitHub Copilot sign-in could not complete. Retry sign-in; existing accounts have been preserved.",
                    };
                }
            }));
            return Ok(());
        }
        *self.cancel.lock().await = None;
        let provider = match provider {
            LoginProvider::Openai => ModelProvider::Openai,
            LoginProvider::Anthropic => ModelProvider::Anthropic,
            LoginProvider::Gemini => ModelProvider::Gemini,
            LoginProvider::Copilot => bail!("Copilot sign-in must use device authorization"),
        };
        let mut child = tokio::process::Command::new("rkat")
            .args(["auth", "login", provider.name(), "--realm", "global"])
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .context("Install rkat to sign in to AI accounts")?;
        *self.status.lock().await = LoginStatus::Waiting;
        let status = Arc::clone(&self.status);
        *operation = Some(tokio::spawn(async move {
            let result = tokio::time::timeout(Duration::from_secs(180), child.wait()).await;
            *status.lock().await = match result {
                Ok(Ok(result)) if result.success() => LoginStatus::Complete,
                _ => LoginStatus::Failed {
                    error: "rkat sign-in did not complete. Retry or run rkat auth login in a terminal on this machine.",
                },
            };
        }));
        Ok(())
    }
    pub async fn cancel(&self) -> Result<()> {
        let mut operation = self.operation.lock().await;
        if let Some(task) = operation.take() {
            if let Some(cancel) = self.cancel.lock().await.take() {
                // Native credential commits settle on owned tasks. Never abort
                // the observer or report cancellation ahead of that outcome.
                cancel.cancel();
                task.await?;
            } else {
                task.abort();
                if let Err(error) = task.await
                    && !error.is_cancelled()
                {
                    return Err(error.into());
                }
                *self.status.lock().await = LoginStatus::Cancelled;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancellation_waits_for_native_commit_and_preserves_its_success() {
        let login = Arc::new(Login::default());
        let cancel = tokio_util::sync::CancellationToken::new();
        *login.cancel.lock().await = Some(cancel.clone());
        *login.status.lock().await = LoginStatus::Device {
            verification_uri: "https://github.com/login/device".into(),
            user_code: "TEST-CODE".into(),
        };
        let (finish, waiting) = tokio::sync::oneshot::channel();
        let status = login.status.clone();
        *login.operation.lock().await = Some(tokio::spawn(async move {
            waiting.await.unwrap();
            *status.lock().await = LoginStatus::CopilotComplete;
        }));
        let cancelling = tokio::spawn({
            let login = login.clone();
            async move { login.cancel().await }
        });
        cancel.cancelled().await;
        assert!(!cancelling.is_finished());
        finish.send(()).unwrap();
        cancelling.await.unwrap().unwrap();
        assert!(matches!(login.status().await, LoginStatus::CopilotComplete));
        login.cancel().await.unwrap();
        assert!(matches!(login.status().await, LoginStatus::CopilotComplete));
    }

    #[tokio::test]
    async fn native_copilot_account_exposes_its_three_routes_without_disclosing_its_source() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let document = r#"
[realm.global.copilot]
source = { kind = "env", env = "MY_PRIVATE_COPILOT_TOKEN" }
options = { integration_id = "private-integration" }
"#;
        std::fs::write(&path, document).unwrap();
        let accounts = accounts_at(&path).await.unwrap();
        assert_eq!(accounts.len(), 3);
        for route in meerkat_copilot::CopilotProviderRoute::ALL {
            let account = accounts
                .iter()
                .find(|account| account.auth_binding.binding.as_str() == route.binding_id())
                .unwrap();
            assert_eq!(account.provider.name(), route.provider().as_str());
            assert_eq!(account.auth_binding.realm, meerkat_core::RealmId::global());
            assert_eq!(account.method, route.token_auth_method());
        }
        let response = serde_json::to_string(&accounts).unwrap();
        assert!(!response.contains("MY_PRIVATE_COPILOT_TOKEN"));
        assert!(!response.contains("private-integration"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), document);
    }

    #[tokio::test]
    async fn api_key_setup_creates_discoverable_native_bindings_and_preserves_other_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[agent]\nmodel = 'gpt-6-astra'\n").unwrap();
        for provider in [
            ModelProvider::Openai,
            ModelProvider::Anthropic,
            ModelProvider::Gemini,
        ] {
            ensure_api_key_binding(&path, provider).await.unwrap();
            ensure_api_key_binding(&path, provider).await.unwrap();
        }
        let accounts = accounts_at(&path).await.unwrap();
        assert_eq!(accounts.len(), 3);
        assert!(accounts.iter().all(|a| a.method == "api_key"));
        let text = std::fs::read_to_string(&path).unwrap();
        let (config, _) = Config::from_persisted_toml(&text).unwrap();
        assert_eq!(config.agent.model, "gpt-6-astra");
        assert!(
            config.realm["global"]
                .auth
                .values()
                .all(|a| a.source == meerkat_core::CredentialSourceSpec::ManagedStore)
        );
        assert!(config.realm["global"].default_binding.is_none());
    }

    #[tokio::test]
    async fn api_key_setup_refuses_to_replace_existing_oauth_account() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        ensure_api_key_binding(&path, ModelProvider::Openai)
            .await
            .unwrap();
        let original = std::fs::read_to_string(&path)
            .unwrap()
            .replace("api_key", "managed_chatgpt_oauth");
        std::fs::write(&path, &original).unwrap();
        assert!(
            ensure_api_key_binding(&path, ModelProvider::Openai)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    }

    #[tokio::test]
    async fn account_discovery_is_empty_without_config_and_redacts_parse_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        assert!(accounts_at(&path).await.unwrap().is_empty());
        std::fs::write(&path, "realm = 'secret-sentinel'").unwrap();
        assert!(
            !accounts_at(&path)
                .await
                .unwrap_err()
                .to_string()
                .contains("sentinel")
        );
    }
}
