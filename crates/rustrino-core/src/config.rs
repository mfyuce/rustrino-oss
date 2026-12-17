use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use tracing::{debug, warn};

/// Tek bir connector instance'ının config kaydı.
///
/// Örnek `conf/connectors/qw.json`:
///
/// ```json
/// {
///   "kind": "quickwit",
///   "catalog": "qw",
///   "options": {
///     "url": "http://quickwit:7280",
///     "default_index": "metrics_idx",
///     "connect_timeout_ms": 3000
///   }
/// }
/// ```
#[derive(Debug, Clone, Deserialize)]
pub struct ConnectorConfig {
    /// Connector tipi — registry'deki [`ConnectorBuilder::kind`] ile eşleşir.
    pub kind: String,

    /// Bu instance'ın catalog adı (Trino tarzı `catalog.schema.table`'da kullanılır).
    pub catalog: String,

    /// Connector'a özel ayarlar — şema connector'a göre değişir.
    #[serde(default)]
    pub options: serde_json::Value,

    /// Critical connector ise, startup'ı fail ettirir.
    #[serde(default)]
    pub critical: bool,

    /// Hata raporlamada kullanılacak kaynak dosya yolu (otomatik doldurulur).
    #[serde(skip)]
    pub source_path: Option<PathBuf>,
}

impl ConnectorConfig {
    /// `options.<key>` alanını tipli olarak parse et.
    pub fn option<T: for<'de> Deserialize<'de>>(&self, key: &str) -> Result<Option<T>> {
        let v = match self.options.get(key) {
            Some(v) => v,
            None => return Ok(None),
        };
        let parsed = serde_json::from_value::<T>(v.clone())
            .with_context(|| format!("connector option `{key}` parse hatası"))?;
        Ok(Some(parsed))
    }

    /// Zorunlu option okuma — yoksa hata.
    pub fn require_option<T: for<'de> Deserialize<'de>>(&self, key: &str) -> Result<T> {
        self.option::<T>(key)?.ok_or_else(|| {
            anyhow!(
                "connector option `{key}` zorunlu (catalog={})",
                self.catalog
            )
        })
    }
}

/// `dir` altındaki tüm `*.json` dosyalarını [`ConnectorConfig`] olarak yükle.
///
/// Dizin yoksa boş liste döner (uyarı log'lanır).
pub fn load_connectors_dir(dir: impl AsRef<Path>) -> Result<Vec<ConnectorConfig>> {
    let dir = dir.as_ref();
    if !dir.exists() {
        warn!(path = %dir.display(), "connector dizini yok, atlanıyor");
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("read_dir {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let raw = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        let mut cfg: ConnectorConfig =
            serde_json::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
        cfg.source_path = Some(path.clone());
        debug!(catalog = %cfg.catalog, kind = %cfg.kind, path = %path.display(), "connector config yüklendi");
        out.push(cfg);
    }
    Ok(out)
}
