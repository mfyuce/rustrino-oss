use std::sync::Arc;

use async_trait::async_trait;
use datafusion::optimizer::OptimizerRule;
use datafusion::prelude::SessionContext;

use crate::config::ConnectorConfig;

/// Bir veri kaynağını rustrino runtime'ına bağlayan birim.
///
/// Connector, kendisine verilen [`SessionContext`]'e:
/// - tablo provider'ları (`ctx.register_table(...)`),
/// - tablo fonksiyonları (`ctx.register_udtf(...)`),
/// - skaler UDF'leri (`ctx.register_udf(...)`)
///
/// kaydeder. `catalog` parametresi, connector'ın isim alanı olarak hangi
/// catalog'u (Trino terminolojisinde) kullanacağını belirtir; multi-catalog
/// support DataFusion `CatalogProvider`'ları üzerinden ileri faza ertelendi.
#[async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Bu connector instance'ının adı (config'te belirtilen `catalog`).
    fn name(&self) -> &str;

    /// Connector tipi (registry, config'teki `kind` ile eşler — örn. `"quickwit"`).
    fn kind(&self) -> &str;

    /// Tabloları / TVF'leri / UDF'leri verilen `ctx`'e kaydet.
    async fn register(&self, ctx: &SessionContext) -> anyhow::Result<()>;

    /// Periyodik schema/catalog yenileme aralığı (saniye). `None` veya `Some(0)`
    /// → devre dışı (default). `Some(n)` ise `ConnectorRegistry::start_refresh_
    /// tasks` her `n` saniyede `register(&ctx)`'i tekrar çağırır — yeni
    /// tablolar / sütunlar runtime'da görünür hale gelir. Catalog provider'lar
    /// üzerine yazılır (DataFusion `register_catalog` overwrite davranışı).
    fn schema_refresh_secs(&self) -> Option<u64> {
        None
    }

    /// Bu connector'ın `SessionContext`'e eklenmesini istediği DataFusion
    /// optimizer kuralları (ör. R07 Quickwit aggregation pushdown). Default boş.
    /// [`crate::registry::ConnectorRegistry::register_all`] her kuralı
    /// `ctx.add_optimizer_rule` ile kurar → hem server hem CLI'da aktif olur.
    /// Kural kendi guard'ıyla ilgisiz planlarda inert olmalıdır.
    fn optimizer_rules(&self) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        Vec::new()
    }
}

/// Bir connector tipini config'ten örnek üreten fabrika.
///
/// Server başlangıcında her bilinen connector tipi için bir builder kayıt
/// edilir; ardından `conf/connectors/*.json` taranır ve `kind` alanına göre
/// uygun builder ile [`Connector`] üretilir.
pub trait ConnectorBuilder: Send + Sync + 'static {
    /// `ConnectorConfig::kind` alanıyla eşleşmesi gereken sabit string.
    fn kind(&self) -> &'static str;

    /// Verilen config'ten [`Connector`] üret.
    fn build(&self, cfg: &ConnectorConfig) -> anyhow::Result<Arc<dyn Connector>>;
}
