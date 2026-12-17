use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::{info, warn};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use openapiv3::OpenAPI;

use rustrino_core::align_batch_to_schema;

use crate::auth::{JwtConfig, JwtTokenManager};
use crate::client::{AuthMode, OpenApiClient, WriteMethod};
use crate::flatten::json_to_record_batch_multi;
use crate::pagination::{fetch_all_pages, PaginationConfig};
use crate::provider::{OpenApiTableProvider, RangeParams, ReadOnlyTable};
use crate::schema_parser::parse_response_fields;
use crate::sigv4::{SigV4Config, SigV4Signer};
use crate::spec::{discover_endpoints, load_spec_text, parse_spec};
use crate::tvf::OaGetTvf;

/// V2 register sırasında spec'ten keşfedilen endpoint'ler için tablo
/// kayıtlarının yapıldığı default schema adı (`<catalog>.default.<table>`).
const DEFAULT_SCHEMA_NAME: &str = "default";

#[derive(Debug)]
pub struct OpenApiConnector {
    name: String,
    client: Arc<OpenApiClient>,
    /// V2: yereldeki OpenAPI 3.x spec dosyası yolu (json).
    spec_path: Option<String>,
    /// V2: HTTP üzerinden çekilecek OpenAPI 3.x spec URL'i (json).
    spec_url: Option<String>,
    /// V2 hardening: declared schema cast sırasında parse fail değerin
    /// null'a düşmesi (false, default) yerine error olarak bubble up
    /// etmesi (true). API drift fail-fast — opt-in.
    strict_cast: bool,
    /// Java connector paritesi: `compat=true` iken V2 tüm kolonları Utf8
    /// olarak register edilir (typed yerine string). V2-a parametersiz
    /// eager probe sonucu cast'le coerce edilir; V2-b/c spec-derived
    /// schema ayrıca Utf8'a indirgenir.
    compat: bool,
    /// R08f: çok-sayfalı yanıtları otomatik traverse. `None` → tek istek.
    /// V2-a probe, V2-b/c provider ve `oa_get` TVF'ine aktarılır.
    pagination: Option<PaginationConfig>,
    /// R08g: kolon range sınırı → query-param eşlemesi (V2-c lazy provider).
    /// Boş → range pushdown yok (downstream'de uygulanır).
    range_params: RangeParams,
    /// R08h: `INSERT INTO` ile yazma izni (default false). true iken
    /// spec-derived tablolar `insert_into` destekler (POST). Build-time'da
    /// auth zorunlu (auth'suz writable connector reddedilir).
    writable: bool,
    /// R08h-2: izin verilen HTTP yazma metodları (default `[Post]`).
    /// `write_methods` config'inden parse edilir; her verb ayrı opt-in.
    write_methods: Vec<WriteMethod>,
}

impl OpenApiConnector {
    fn tvf_name(&self) -> String {
        if self.name == "oa" {
            "oa_get".to_string()
        } else {
            format!("{}_get", self.name)
        }
    }

    fn has_spec(&self) -> bool {
        self.spec_path.is_some() || self.spec_url.is_some()
    }

    /// Spec'i yükle, parametresiz GET'leri keşfet, her birini eager
    /// probe fetch'le `MemTable` olarak `<catalog>.default.<table>` altına
    /// register et. Tek tek endpoint hatası fatal değil — warn'la geç.
    async fn register_spec_tables(&self, ctx: &SessionContext) -> Result<()> {
        let text = load_spec_text(
            self.spec_path.as_deref(),
            self.spec_url.as_deref(),
            self.client.http_client(),
        )
        .await?;
        let endpoints = discover_endpoints(&text)?;
        // Schema parser için aynı spec'i tekrar parse et (V2-b/c
        // path-param'lı endpoint'lerde `parse_response_fields` Operation
        // + Components ister; discover_endpoints zaten parse edip atıyor).
        let parsed_spec: OpenAPI =
            parse_spec(&text).context("openapi spec re-parse for schema discovery")?;
        let components_for_schema = parsed_spec.components.as_ref();

        let schema_provider = Arc::new(MemorySchemaProvider::new());
        let mut registered = 0usize;
        let mut registered_param_endpoints = 0usize;
        let mut deferred_no_schema = 0usize;
        for ep in &endpoints {
            // Path-param'lı veya required-query'li endpoint → V2-b path-
            // pushdown (yeni `OpenApiTableProvider`); spec'te response
            // schema şart, yoksa V2-c'ye defer.
            if !ep.is_parameter_free() {
                // V2-b/c: path-param ve/veya required-query'li endpoint
                // → `OpenApiTableProvider`. Spec'te response schema şart;
                // yoksa skip + warn (probe imkansız).
                if let Some(provider) = build_param_provider(
                    ep,
                    &parsed_spec,
                    components_for_schema,
                    self.client.clone(),
                    self.strict_cast,
                    self.compat,
                    self.pagination.clone(),
                    self.range_params.clone(),
                    self.writable,
                    self.write_methods.clone(),
                ) {
                    if let Err(e) =
                        schema_provider.register_table(ep.table_name.clone(), Arc::new(provider))
                    {
                        warn!(
                            catalog = %self.name,
                            table = %ep.table_name,
                            path = %ep.http_path,
                            err = %e,
                            "openapi V2-b/c register_table fail — atlandı"
                        );
                        continue;
                    }
                    registered_param_endpoints += 1;
                } else {
                    deferred_no_schema += 1;
                }
                continue;
            }
            // R08h: writable connector'da parametresiz endpoint'i de lazy
            // provider'a yönlendir — `insert_into` ancak orada var. Eager-probe
            // MemTable salt-okunur. Spec'te response schema varsa lazy kur;
            // yoksa (probe imkansız değil ama yazılamaz) eager probe'a düş.
            if self.writable {
                if let Some(provider) = build_param_provider(
                    ep,
                    &parsed_spec,
                    components_for_schema,
                    self.client.clone(),
                    self.strict_cast,
                    self.compat,
                    self.pagination.clone(),
                    self.range_params.clone(),
                    self.writable,
                    self.write_methods.clone(),
                ) {
                    if let Err(e) =
                        schema_provider.register_table(ep.table_name.clone(), Arc::new(provider))
                    {
                        warn!(
                            catalog = %self.name,
                            table = %ep.table_name,
                            path = %ep.http_path,
                            err = %e,
                            "openapi writable lazy register_table fail — atlandı"
                        );
                        continue;
                    }
                    registered_param_endpoints += 1;
                    continue;
                }
                // Spec schema yok → eager probe'a düş (salt-okunur kalır).
            }
            match fetch_all_pages(&self.client, &ep.http_path, None, self.pagination.as_ref()).await
            {
                Ok(pages) => match json_to_record_batch_multi(&pages) {
                    Ok(batch) => {
                        // compat=true → tüm kolonları Utf8'a coerce et.
                        let final_batch = if self.compat {
                            let utf8_schema = coerce_schema_to_utf8(&batch.schema());
                            match align_batch_to_schema(&batch, utf8_schema, false) {
                                Ok(b) => b,
                                Err(e) => {
                                    warn!(
                                        catalog = %self.name,
                                        table = %ep.table_name,
                                        err = %e,
                                        "openapi compat coerce fail — atlandı"
                                    );
                                    continue;
                                }
                            }
                        } else {
                            batch
                        };
                        let mem = MemTable::try_new(final_batch.schema(), vec![vec![final_batch]])
                            .context("openapi MemTable build")?;
                        // R08h: salt-okunur sarmala — çıplak MemTable insert'leri
                        // belleğe kabul edip sessizce düşürürdü.
                        let table = ReadOnlyTable::new(Arc::new(mem), ep.http_path.clone());
                        if let Err(e) =
                            schema_provider.register_table(ep.table_name.clone(), Arc::new(table))
                        {
                            warn!(
                                catalog = %self.name,
                                table = %ep.table_name,
                                path = %ep.http_path,
                                err = %e,
                                "openapi register_table fail — atlandı"
                            );
                            continue;
                        }
                        registered += 1;
                    }
                    Err(e) => warn!(
                        catalog = %self.name,
                        table = %ep.table_name,
                        path = %ep.http_path,
                        err = %e,
                        "openapi probe flatten fail — atlandı"
                    ),
                },
                Err(e) => warn!(
                    catalog = %self.name,
                    table = %ep.table_name,
                    path = %ep.http_path,
                    err = %e,
                    "openapi probe fetch fail — atlandı"
                ),
            }
        }

        let catalog = Arc::new(MemoryCatalogProvider::new());
        catalog
            .register_schema(DEFAULT_SCHEMA_NAME, schema_provider)
            .context("openapi default schema register")?;
        ctx.register_catalog(&self.name, catalog);

        info!(
            catalog = %self.name,
            schema = %DEFAULT_SCHEMA_NAME,
            discovered = endpoints.len(),
            registered,
            registered_param_endpoints,
            deferred_no_schema,
            "OpenAPI V2 spec endpoint'leri register edildi"
        );
        Ok(())
    }
}

#[async_trait]
impl Connector for OpenApiConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "openapi"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let tvf_name = self.tvf_name();
        ctx.register_udtf(
            &tvf_name,
            Arc::new(OaGetTvf::new(self.client.clone(), self.pagination.clone())),
        );
        info!(
            catalog = %self.name,
            url = %self.client.base_url(),
            tvf = %tvf_name,
            "OpenAPI connector hazır"
        );

        if self.has_spec() {
            self.register_spec_tables(ctx).await?;
        }
        Ok(())
    }
}

pub struct OpenApiBuilder;

impl ConnectorBuilder for OpenApiBuilder {
    fn kind(&self) -> &'static str {
        "openapi"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg
            .require_option("url")
            .context("openapi `url` zorunlu (örn https://petstore3.swagger.io/api/v3)")?;
        let connect_ms: u64 = cfg.option("connect_timeout_ms")?.unwrap_or(3_000);
        let read_ms: u64 = cfg.option("read_timeout_ms")?.unwrap_or(15_000);

        // Static bearer (V1) — `auth_bearer_env` env'inden okunur.
        let bearer_token: Option<String> =
            if let Some(env_name) = cfg.option::<String>("auth_bearer_env")? {
                Some(std::env::var(&env_name).with_context(|| {
                    format!(
                        "openapi auth_bearer_env=`{env_name}` set değil (catalog={})",
                        cfg.catalog
                    )
                })?)
            } else {
                None
            };

        // JWT/OAuth2 (V2-d) — `auth_jwt` block'u. Tanımlıysa statik
        // bearer'dan öncelikli (statik bearer yok sayılır).
        let jwt_cfg: Option<JwtConfig> = cfg.option("auth_jwt")?;

        // R08k: AWS SigV4 — `auth_sigv4` block'u. En spesifik imza şeması;
        // tanımlıysa JWT/bearer'dan öncelikli.
        let sigv4_cfg: Option<SigV4Config> = cfg.option("auth_sigv4")?;

        // Ek static header'lar
        let extra_headers: Vec<(String, String)> = cfg
            .option::<HashMap<String, String>>("headers")?
            .unwrap_or_default()
            .into_iter()
            .collect();

        let connect = Duration::from_millis(connect_ms);
        let read = Duration::from_millis(read_ms);

        let auth = if let Some(sc) = sigv4_cfg {
            // R08k: SigV4 — credential'lar env'den şimdi resolve edilir
            // (eksikse config-load aşamasında patlar). İmza her istekte
            // method+URL+body üzerinden hesaplanır.
            AuthMode::SigV4(Arc::new(SigV4Signer::new(sc)?))
        } else if let Some(jc) = jwt_cfg {
            // JWT manager'ın token endpoint çağrısı için kendi inner
            // reqwest client'ı yeterli — connector client'ından farklı
            // header set'i; manager Bearer'ı login'de göndermez.
            let mgr_http = reqwest::Client::builder()
                .connect_timeout(connect)
                .timeout(read)
                .user_agent(concat!("rustrino/", env!("CARGO_PKG_VERSION")))
                .build()
                .context("openapi JWT manager reqwest client build")?;
            let mgr = JwtTokenManager::new(jc, mgr_http)?;
            AuthMode::Jwt(mgr)
        } else {
            match bearer_token {
                Some(t) => AuthMode::Bearer(t),
                None => AuthMode::None,
            }
        };

        // R08j: opsiyonel response TTL cache (`cache_ttl_secs`, default 0 =
        // kapalı; `cache_capacity`, default 256). qw connector paritesi.
        let cache_ttl_secs: u64 = cfg.option("cache_ttl_secs")?.unwrap_or(0);
        let cache_capacity: u64 = cfg.option("cache_capacity")?.unwrap_or(256);
        let client = OpenApiClient::with_auth(&url, connect, read, auth, extra_headers)?
            .with_response_cache(Duration::from_secs(cache_ttl_secs), cache_capacity);

        let spec_path: Option<String> = cfg.option("spec_path")?;
        let spec_url: Option<String> = cfg.option("spec_url")?;
        let strict_cast: bool = cfg.option("strict_cast")?.unwrap_or(false);
        let compat: bool = cfg.option("compat")?.unwrap_or(false);
        let pagination: Option<PaginationConfig> = cfg.option("pagination")?;
        let range_params: RangeParams = cfg.option("range_params")?.unwrap_or_default();

        // R08h: yazma izni (default false). Build-time güvenlik: writable bir
        // connector auth'suz olamaz — yanlışlıkla açık (kimliksiz) yazma
        // yüzeyini engeller. (Ayrıca runtime'da `RUSTRINO_ALLOW_WRITES` env
        // kill-switch'i `insert_into`'da kontrol edilir.)
        let writable: bool = cfg.option("writable")?.unwrap_or(false);
        if writable && client.auth_is_none() {
            anyhow::bail!(
                "openapi `{}`: `writable: true` auth gerektirir (auth_bearer_env / auth_jwt / \
                 auth_sigv4) — kimliksiz yazma yüzeyi reddedildi",
                cfg.catalog
            );
        }

        // R08h-2: `write_methods` allowlist (default ["POST"]). Her verb ayrı
        // opt-in: INSERT→POST, UPDATE→PUT, DELETE→DELETE. Bilinmeyen verb → hata.
        let write_methods: Vec<WriteMethod> = match cfg.option::<Vec<String>>("write_methods")? {
            None => vec![WriteMethod::Post],
            Some(list) => list
                .iter()
                .map(|m| match m.to_ascii_uppercase().as_str() {
                    "POST" => Ok(WriteMethod::Post),
                    "PUT" => Ok(WriteMethod::Put),
                    "DELETE" => Ok(WriteMethod::Delete),
                    other => Err(anyhow::anyhow!(
                        "openapi `{}`: geçersiz write_methods değeri `{other}` (POST/PUT/DELETE)",
                        cfg.catalog
                    )),
                })
                .collect::<Result<Vec<_>>>()?,
        };

        Ok(Arc::new(OpenApiConnector {
            name: cfg.catalog.clone(),
            client: Arc::new(client),
            spec_path,
            spec_url,
            strict_cast,
            compat,
            pagination,
            range_params,
            writable,
            write_methods,
        }))
    }
}

/// Aynı kolon adlarıyla, hepsi `Utf8` ve nullable olan yeni `Schema`.
/// `compat=true` paritesi için kullanılır (Java connector ile birebir).
fn coerce_schema_to_utf8(src: &datafusion::arrow::datatypes::SchemaRef) -> Arc<Schema> {
    let fields: Vec<Field> = src
        .fields()
        .iter()
        .map(|f| Field::new(f.name(), DataType::Utf8, true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// V2-b yardımcı: parsed spec içinde endpoint'in path'i ile eşleşen
/// path-item'ı bul, response schema'sını parse et, başarılıysa
/// [`OpenApiTableProvider`] kur. Schema yoksa `None`. `compat=true` iken
/// spec-derived field'ların tipi `Utf8`'a indirgenir.
#[allow(clippy::too_many_arguments)]
fn build_param_provider(
    ep: &crate::spec::DiscoveredEndpoint,
    spec: &OpenAPI,
    components: Option<&openapiv3::Components>,
    client: Arc<OpenApiClient>,
    strict_cast: bool,
    compat: bool,
    pagination: Option<PaginationConfig>,
    range_params: RangeParams,
    writable: bool,
    write_methods: Vec<WriteMethod>,
) -> Option<OpenApiTableProvider> {
    let item_ref = spec.paths.paths.get(&ep.http_path)?;
    let item = match item_ref {
        openapiv3::ReferenceOr::Item(it) => it,
        openapiv3::ReferenceOr::Reference { .. } => return None,
    };
    let op = item.get.as_ref()?;
    let fields = parse_response_fields(op, components).ok()??;
    if fields.is_empty() {
        return None;
    }
    let final_fields: Vec<Field> = if compat {
        fields
            .into_iter()
            .map(|f| Field::new(f.name(), DataType::Utf8, true))
            .collect()
    } else {
        fields
    };
    let schema = Arc::new(Schema::new(final_fields));
    Some(OpenApiTableProvider::new(
        client,
        ep.http_path.clone(),
        schema,
        ep.path_params.clone(),
        ep.query_params.clone(),
        strict_cast,
        pagination,
        range_params,
        writable,
        write_methods,
    ))
}
