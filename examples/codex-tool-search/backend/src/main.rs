use codex_proxy_plugin_tool_search::{
    app::plugin,
    config::Config,
    manifest::{PLUGIN_ID, manifest},
};
use gateway_plugin_sdk::client::{PluginSession, SessionConfig, SessionError};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let session = PluginSession::accept(
        tokio::io::stdin(),
        tokio::io::stdout(),
        SessionConfig::default(),
    )
    .await?;
    let handshake = session.handshake();
    if handshake.plugin_id != PLUGIN_ID || handshake.contributes != manifest()?.contributes {
        return Err(SessionError::Handshake.into());
    }
    let config = Config::from_value(&handshake.configuration)?;
    session.run(plugin(config)?).await?;
    Ok(())
}
