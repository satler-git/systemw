//! Optional `ext-harmion` Extension implementation and its node-local
//! credential store adapter.

use std::sync::Arc;

use async_trait::async_trait;
use harmion_client::protocol::frontier::{Frontier, MAX_TIMEOUT_MS};
use systemw_domain::ExtId;
use systemw_node::Node;
use systemw_runtime::extension::ExtensionAdminError;
use systemw_runtime::{
    CapabilityRegistry, Extension, ExtensionContext, ExtensionError, HealthStatus, TriggerSource,
};

use crate::EXTENSION_ID;
use crate::admin::{
    HarmionConnectComplete, HarmionConnectPoll, HarmionConnectStartRequest, HarmionConnectStarted,
    HarmionPendingSummary, HarmionStatus, OP_CONNECT_COMPLETE, OP_CONNECT_POLL, OP_CONNECT_START,
    OP_STATUS, manager_error_code,
};
use crate::config::{HarmionConfig, SUBSCRIBE_TRIGGER_INTERFACE};
use crate::credentials::CredentialStore;
use crate::manager::{HarmionManager, ManagerError};
use crate::provider::HarmionContentProvider;
use crate::subscribe::SubscribeTriggerSource;

/// Frontier wait budget used on handoff resume.
const FRONTIER_WAIT_TIMEOUT_MS: u64 = 5_000;

struct NodeCredentialStore {
    node: Arc<Node>,
}

impl CredentialStore for NodeCredentialStore {
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        self.node.secret_get(name).map_err(|err| err.to_string())
    }

    fn set(&self, name: &str, value: &[u8]) -> Result<(), String> {
        self.node
            .secret_set(name, value)
            .map_err(|err| err.to_string())
    }

    fn remove(&self, name: &str) -> Result<(), String> {
        self.node
            .secret_remove(name)
            .map(|_| ())
            .map_err(|err| err.to_string())
    }
}

/// Node-local Harmion integration extension.
pub struct HarmionExtension {
    id: ExtId,
    manager: HarmionManager,
}

impl HarmionExtension {
    /// Creates the extension bound to the node's encrypted Secret Store.
    pub fn new(node: Arc<Node>) -> Self {
        let store = Arc::new(NodeCredentialStore { node });
        let manager = HarmionManager::new(store);
        let id = ExtId::parse(EXTENSION_ID).expect("harmion is a valid extension id");
        Self { id, manager }
    }

    /// Shared credential manager/health handle used by daemon admin commands.
    pub fn manager(&self) -> HarmionManager {
        self.manager.clone()
    }

    fn parse_config(&self, ctx: &ExtensionContext) -> Result<HarmionConfig, ExtensionError> {
        HarmionConfig::from_extension_config(ctx.config.as_ref())
    }

    /// Stable admin error from a manager failure.
    fn manager_admin_error(err: ManagerError) -> ExtensionAdminError {
        let code = manager_error_code(&err);
        ExtensionAdminError::new(code, err.to_string())
    }

    async fn admin_status(&self) -> Result<String, ExtensionAdminError> {
        let health = self.manager.health().get();
        let (health_code, health_message) = match &health {
            HealthStatus::Ready => ("ok".to_owned(), None),
            other => other
                .reason()
                .map(|reason| (reason.code.clone(), Some(reason.message.clone())))
                .unwrap_or_else(|| ("ok".to_owned(), None)),
        };
        let pending = self
            .manager
            .pending()
            .await
            .map_err(Self::manager_admin_error)?
            .map(|pending| HarmionPendingSummary {
                connection_id: pending.connection_id,
                redirect_uri: pending.redirect_uri,
                expires_at_micros: pending.expires_at_micros,
                verification_url: pending.verification_url,
            });
        encode_admin(&HarmionStatus {
            registered: true,
            health_code,
            health_message,
            pending,
        })
    }

    async fn admin_connect_start(
        &self,
        payload_json: Option<&str>,
    ) -> Result<String, ExtensionAdminError> {
        let payload_json = payload_json.ok_or_else(|| {
            ExtensionAdminError::new("invalid_request", "connect-start requires a JSON payload")
        })?;
        let request: HarmionConnectStartRequest =
            serde_json::from_str(payload_json).map_err(|err| {
                ExtensionAdminError::new(
                    "invalid_request",
                    format!("invalid connect-start payload: {err}"),
                )
            })?;
        let started = self
            .manager
            .connect_start_from_json(
                &request.connection_json,
                request.oauth_root_pem.as_deref(),
                request.redirect_uri,
                request.force_new,
            )
            .await
            .map_err(Self::manager_admin_error)?;
        encode_admin(&HarmionConnectStarted {
            connection_id: started.connection_id,
            redirect_uri: started.redirect_uri,
            expires_at_micros: started.expires_at_micros,
            verification_url: started.verification_url,
        })
    }

    async fn admin_connect_poll(&self) -> Result<String, ExtensionAdminError> {
        let poll = self
            .manager
            .connect_poll()
            .await
            .map_err(Self::manager_admin_error)?;
        encode_admin(&HarmionConnectPoll {
            status: poll.status,
            expires_at_micros: poll.expires_at_micros,
        })
    }

    async fn admin_connect_complete(&self) -> Result<String, ExtensionAdminError> {
        let complete = self
            .manager
            .connect_complete()
            .await
            .map_err(Self::manager_admin_error)?;
        encode_admin(&HarmionConnectComplete {
            connection_id: complete.connection_id,
            client_id: complete.client_id,
            scope: complete.scope,
            health_code: complete.health_code,
        })
    }
}

/// Serializes an admin reply; a serialization failure is an internal error and
/// never includes the payload itself.
fn encode_admin<T: serde::Serialize>(value: &T) -> Result<String, ExtensionAdminError> {
    serde_json::to_string(value).map_err(|err| {
        ExtensionAdminError::new("internal", format!("failed to encode admin reply: {err}"))
    })
}

fn map_manager(err: ManagerError) -> ExtensionError {
    ExtensionError::new(err.to_string())
}

#[async_trait]
impl Extension for HarmionExtension {
    fn id(&self) -> &ExtId {
        &self.id
    }

    fn wit_imports(&self) -> Vec<String> {
        crate::declared_wit().0
    }

    fn wit_exports(&self) -> Vec<String> {
        crate::declared_wit().1
    }

    fn validate_config(&self, ctx: &ExtensionContext) -> Result<(), ExtensionError> {
        self.parse_config(ctx).map(|_| ())
    }

    fn validate_instance_contract(
        &self,
        ctx: &ExtensionContext,
        _component_imports: &[String],
        component_exports: &[String],
    ) -> Result<(), ExtensionError> {
        let config = self.parse_config(ctx)?;
        let exports_subscribe = component_exports
            .iter()
            .any(|interface| interface == SUBSCRIBE_TRIGGER_INTERFACE);
        match (&config.subscribe, exports_subscribe) {
            (Some(_), false) => Err(ExtensionError::new(format!(
                "`[ext.harmion.subscribe]` requires exporting `{SUBSCRIBE_TRIGGER_INTERFACE}`"
            ))),
            (None, true) => Err(ExtensionError::new(format!(
                "exporting `{SUBSCRIBE_TRIGGER_INTERFACE}` requires `[ext.harmion.subscribe]`"
            ))),
            _ => Ok(()),
        }
    }

    fn register_capabilities(
        &self,
        ctx: &ExtensionContext,
        registry: &mut dyn CapabilityRegistry,
    ) -> Result<(), ExtensionError> {
        let config = self.parse_config(ctx)?;
        registry.register_content_provider(Arc::new(HarmionContentProvider::new(
            self.manager.clone(),
            config,
        )));
        Ok(())
    }

    fn trigger_sources(
        &self,
        ctx: &ExtensionContext,
    ) -> Result<Vec<Box<dyn TriggerSource>>, ExtensionError> {
        let config = self.parse_config(ctx)?;
        let Some(subscribe) = &config.subscribe else {
            return Ok(Vec::new());
        };
        let source = SubscribeTriggerSource::new(
            self.manager.clone(),
            &subscribe.condition_json,
            config.clone(),
        )?;
        Ok(vec![Box::new(source)])
    }

    fn health(&self) -> HealthStatus {
        self.manager.health().get()
    }

    async fn refresh_health(&self) {
        self.manager.refresh_health().await;
    }

    async fn check_provisioned(&self, ctx: &ExtensionContext) -> Result<(), ExtensionError> {
        self.parse_config(ctx)?;
        self.manager.verify_provisioning().await;
        let health = self.manager.health().get();
        if let Some(reason) = health.reason() {
            return Err(ExtensionError::new(format!(
                "{}: {}",
                reason.code, reason.message
            )));
        }
        Ok(())
    }

    async fn on_freeze(&self, ctx: &ExtensionContext) -> Result<Option<Vec<u8>>, ExtensionError> {
        self.parse_config(ctx)?;
        let frontier = self
            .manager
            .run_read_only(|client| async move { client.frontier().await })
            .await
            .map_err(map_manager)?;
        let hex = frontier.encode_hex();
        let bytes = harmion_client::protocol::unhex::<72>(&hex)
            .map_err(|_| ExtensionError::new("invalid Harmion frontier encoding"))?;
        Ok(Some(bytes.to_vec()))
    }

    async fn on_before_resume(
        &self,
        ctx: &ExtensionContext,
        state: Option<&[u8]>,
    ) -> Result<(), ExtensionError> {
        self.parse_config(ctx)?;
        let state = state.ok_or_else(|| {
            ExtensionError::new("missing Harmion frontier in `ext_state`; refusing resume")
        })?;
        if state.len() != 72 {
            return Err(ExtensionError::new(
                "invalid Harmion frontier length in `ext_state`; refusing resume",
            ));
        }
        let hex = harmion_client::protocol::hex(state);
        let frontier = Frontier::parse_hex(&hex)
            .map_err(|_| ExtensionError::new("invalid Harmion frontier in `ext_state`"))?;
        let wait = self
            .manager
            .run_read_only(move |client| async move {
                client
                    .frontier_wait(&frontier, Some(FRONTIER_WAIT_TIMEOUT_MS))
                    .await
            })
            .await
            .map_err(map_manager)?;
        if wait.accepted && !wait.timed_out {
            Ok(())
        } else {
            Err(ExtensionError::new(format!(
                "Harmion frontier wait did not complete within {FRONTIER_WAIT_TIMEOUT_MS} ms (max {MAX_TIMEOUT_MS} ms)"
            )))
        }
    }

    async fn handle_admin(
        &self,
        op: &str,
        payload_json: Option<&str>,
    ) -> Option<Result<String, ExtensionAdminError>> {
        Some(match op {
            OP_STATUS => self.admin_status().await,
            OP_CONNECT_START => self.admin_connect_start(payload_json).await,
            OP_CONNECT_POLL => self.admin_connect_poll().await,
            OP_CONNECT_COMPLETE => self.admin_connect_complete().await,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Credential store stub: the WIT declaration tests never touch secrets.
    struct NullStore;

    impl CredentialStore for NullStore {
        fn get(&self, _name: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }

        fn set(&self, _name: &str, _value: &[u8]) -> Result<(), String> {
            Ok(())
        }

        fn remove(&self, _name: &str) -> Result<(), String> {
            Ok(())
        }
    }

    fn extension() -> HarmionExtension {
        HarmionExtension {
            id: ExtId::parse(EXTENSION_ID).expect("harmion is a valid extension id"),
            manager: HarmionManager::new(Arc::new(NullStore)),
        }
    }

    #[test]
    fn wit_imports_and_exports_come_from_the_single_declaration() {
        let (declared_imports, declared_exports) = crate::declared_wit();
        let extension = extension();
        assert_eq!(extension.wit_imports(), declared_imports);
        assert_eq!(extension.wit_exports(), declared_exports);
        assert_eq!(
            extension.wit_imports(),
            vec![crate::config::CONTENT_INTERFACE.to_owned()]
        );
        assert_eq!(
            extension.wit_exports(),
            vec![crate::config::SUBSCRIBE_TRIGGER_INTERFACE.to_owned()]
        );
    }
}
