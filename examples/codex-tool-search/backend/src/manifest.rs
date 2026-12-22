use gateway_plugin_sdk::{Manifest, ManifestError};

pub const PLUGIN_ID: &str = "local.codex-tool-search";

/// 读取打包器和运行注册共同使用的作者清单
///
/// # Errors
///
/// 作者清单无效时返回错误
pub fn manifest() -> Result<Manifest, ManifestError> {
    Manifest::from_author_slice(include_bytes!("../../plugin.json"))
}
