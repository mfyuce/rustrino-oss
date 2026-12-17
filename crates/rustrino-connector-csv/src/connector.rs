use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// Local-CSV connector.
///
/// Verilen `path` (dizin) altındaki her `*.csv` dosyası
/// `<catalog>.public.<stem>` SQL path'iyle erişilir. Şema inference
/// CSV header satırından yapılır; tipler DataFusion'un default CSV
/// reader'ı tarafından çıkarsanır (Int64/Float64/Utf8/Date32...).
pub struct CsvConnector {
    name: String,
    path: PathBuf,
    has_header: bool,
    delimiter: u8,
    file_extension: String,
}

#[async_trait]
impl Connector for CsvConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "csv"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let dir = &self.path;
        if !dir.is_dir() {
            anyhow::bail!("csv path is not a directory: {}", dir.display());
        }

        let catalog = Arc::new(MemoryCatalogProvider::new());
        let schema = Arc::new(MemorySchemaProvider::new());

        let mut file_count = 0usize;
        for entry in
            std::fs::read_dir(dir).with_context(|| format!("read_dir {}", dir.display()))?
        {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
                continue;
            };
            if !ext.eq_ignore_ascii_case(&self.file_extension) {
                continue;
            }
            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("table")
                .to_string();

            let url = ListingTableUrl::parse(path.to_string_lossy().as_ref())
                .with_context(|| format!("ListingTableUrl::parse {}", path.display()))?;
            let format = Arc::new(
                CsvFormat::default()
                    .with_has_header(self.has_header)
                    .with_delimiter(self.delimiter),
            );
            let options = ListingOptions::new(format)
                .with_file_extension(format!(".{}", self.file_extension));

            let inferred = options
                .infer_schema(&ctx.state(), &url)
                .await
                .with_context(|| format!("infer schema for {}", path.display()))?;

            let config = ListingTableConfig::new(url)
                .with_listing_options(options)
                .with_schema(inferred);
            let table = Arc::new(
                ListingTable::try_new(config)
                    .with_context(|| format!("ListingTable::try_new {}", path.display()))?,
            );
            schema
                .register_table(stem.clone(), table)
                .with_context(|| format!("register_table {stem}"))?;
            file_count += 1;
        }

        catalog
            .register_schema("public", schema)
            .map_err(|e| anyhow::anyhow!("register schema public: {e}"))?;
        ctx.register_catalog(&self.name, catalog);

        info!(
            catalog = %self.name,
            path = %dir.display(),
            files = file_count,
            "CSV connector hazır",
        );
        Ok(())
    }
}

pub struct CsvBuilder;

impl ConnectorBuilder for CsvBuilder {
    fn kind(&self) -> &'static str {
        "csv"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let path: String = cfg
            .require_option("path")
            .context("csv `path` zorunlu (a directory containing *.csv files)")?;
        let has_header: bool = cfg.option("has_header")?.unwrap_or(true);
        let delimiter_str: String = cfg.option("delimiter")?.unwrap_or_else(|| ",".to_string());
        let delimiter = delimiter_str.as_bytes().first().copied().unwrap_or(b',');
        let file_extension: String = cfg
            .option("file_extension")?
            .unwrap_or_else(|| "csv".to_string());

        Ok(Arc::new(CsvConnector {
            name: cfg.catalog.clone(),
            path: PathBuf::from(path),
            has_header,
            delimiter,
            file_extension,
        }))
    }
}
