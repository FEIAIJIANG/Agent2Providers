//! Muse2API native provider: first milestone is safe account import only.
//!
//! Chat is deliberately disabled until the Chromium/CDP runtime and the real
//! Muse web workflow are implemented and verified. Never advertise a capability
//! that this module cannot actually perform.

use agent2api_provider_protocol as proto;
use agent2api_provider_sdk::{Provider, ProviderMeta, SendFuture};
use serde_json::{json, Map, Value};

mod accounts;

pub const ID: &str = "muse";

pub struct MuseProvider;

impl Provider for MuseProvider {
    fn meta(&self) -> ProviderMeta {
        ProviderMeta::new(ID, "Muse2API")
            .with_capabilities(proto::Capabilities {
                chat: false,
                stateful: false,
                refresh: false,
                model_refresh: false,
                usage: false,
                checkin: false,
                claims: false,
                web_login: false,
                sse_model_rewrite: false,
                sse_strip_newline_chunks: false,
                anonymous_default_session: false,
                system_proxy_when_unset: false,
                refresh_uses_account: true,
                supports_default_model: false,
                env_credentials: false,
            })
            .with_login(vec![proto::LoginMethod::Token {
                label: "Muse Cookie".to_string(),
                placeholder: "粘贴 Muse Cookie（需包含 hatch_sess）".to_string(),
                extra_fields: vec![],
            }])
    }

    fn normalize_account<'a>(
        &'a self,
        _ctx: &'a agent2api_provider_sdk::PluginCtx,
        input: proto::NormalizeInput,
    ) -> SendFuture<'a, proto::NormalizedAccount> {
        Box::pin(async move { accounts::normalize(input) })
    }

    fn account_view(&self, secret: &Value) -> Result<proto::AccountView, String> {
        Ok(accounts::view(secret))
    }

    fn account_identity(&self, secret: &Value) -> Result<String, String> {
        Ok(secret.get("identity").and_then(Value::as_str).unwrap_or("").to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_does_not_advertise_chat_before_runtime_exists() {
        let meta = MuseProvider.meta();
        assert!(!meta.capabilities.chat);
        assert!(!meta.capabilities.stateful);
        assert_eq!(meta.id, ID);
    }

    #[test]
    fn account_view_never_contains_cookie_values() {
        let secret = json!({
            "name": "Muse test",
            "identity": "",
            "cookies": {"hatch_sess": "do-not-leak-this"},
            "cookies_exp": {},
        });
        let public = accounts::view(&secret);
        let rendered = public.to_string();
        assert!(!rendered.contains("do-not-leak-this"));
        assert_eq!(public["cookieCount"], 1);
    }
}
