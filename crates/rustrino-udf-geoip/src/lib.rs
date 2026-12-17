//! rustrino-udf-geoip: GeoIP scalar UDF'leri (MaxMind / IP2Location MMDB tabanlı).
//!
//! Java connector parity:
//! - `ip_to_country(ip VARCHAR) -> VARCHAR` — ISO 2-harf ülke kodu (TR, US, ...).
//! - `ip_to_latitude(ip VARCHAR) -> DOUBLE`
//! - `ip_to_longitude(ip VARCHAR) -> DOUBLE`
//!
//! Yapılandırma — env değişkenleri (Java connector ile birebir):
//! - `RUSTRINO_GEOIP_COUNTRY_DB` — Country MMDB yolu (örn. `GeoLite2-Country.mmdb`).
//! - `RUSTRINO_GEOIP_CITY_DB` — City MMDB yolu (örn. `GeoLite2-City.mmdb`).
//! - `RUSTRINO_GEOIP_USE_MMAP` — `1`/`true` (case-insensitive) iken MMDB'ler
//!   mmap'lı olarak açılır (memmap2). Default `false` — readfile (heap'e
//!   tüm DB okunur). Büyük City DB (~70MB) için RAM tasarrufu.
//!
//! İkisi de **opsiyonel**. Country DB lat/lon vermez; City DB iso_code da
//! içerir. Lookup önceliği: Country varsa Country'e bak; yoksa City'e
//! düş (sadece `ip_to_country`).
//!
//! MMDB **asla repo içinde değildir** — runtime mount edilir
//! (MaxMind / IP2Location EULA, `.gitignore`'da `*.mmdb` enforced).

use std::any::Any;
use std::net::IpAddr;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Float64Builder, StringArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use maxminddb::{geoip2, Mmap, Reader};
use tracing::{info, warn};

pub const NAME: &str = "rustrino-udf-geoip";

pub const ENV_COUNTRY_DB: &str = "RUSTRINO_GEOIP_COUNTRY_DB";
pub const ENV_CITY_DB: &str = "RUSTRINO_GEOIP_CITY_DB";
pub const ENV_USE_MMAP: &str = "RUSTRINO_GEOIP_USE_MMAP";

/// Açık bir MMDB reader: heap-buffer (readfile) veya mmap.
/// Lookup tarafında enum üzerinden dispatch — `maxminddb::Reader<S>` her
/// iki backing tipi de (`Vec<u8>` ve `Mmap`) `AsRef<[u8]>` üzerinden
/// destekler.
#[derive(Debug)]
pub enum DbReader {
    File(Reader<Vec<u8>>),
    Mmap(Reader<Mmap>),
}

impl DbReader {
    fn lookup_country_iso(&self, ip: IpAddr) -> Option<String> {
        match self {
            Self::File(r) => lookup_country_generic(r, ip),
            Self::Mmap(r) => lookup_country_generic(r, ip),
        }
    }

    fn lookup_city(&self, ip: IpAddr) -> Option<geoip2::City<'_>> {
        match self {
            Self::File(r) => lookup_city_generic(r, ip),
            Self::Mmap(r) => lookup_city_generic(r, ip),
        }
    }
}

/// Açık MMDB reader'larını paylaşılabilir tutar. Reader'lar thread-safe
/// (`maxminddb::Reader<S>` `S: Send + Sync` koşulunda `Sync`); `Arc` ile
/// UDF instance'ları arasında paylaşılır.
#[derive(Debug, Default)]
pub struct GeoIpReader {
    pub country: Option<DbReader>,
    pub city: Option<DbReader>,
}

impl GeoIpReader {
    /// Env değişkenlerinden MMDB'leri açmayı dene; açılamayanlar atlanır
    /// (warn log'u ile). Hiçbiri yoksa `is_empty()` `true` döner.
    /// `RUSTRINO_GEOIP_USE_MMAP` truthy ise mmap moduna geçer.
    pub fn from_env() -> Self {
        let use_mmap = env_truthy(ENV_USE_MMAP);
        let country = open_env_db(ENV_COUNTRY_DB, use_mmap);
        let city = open_env_db(ENV_CITY_DB, use_mmap);
        Self { country, city }
    }

    pub fn is_empty(&self) -> bool {
        self.country.is_none() && self.city.is_none()
    }

    /// Country DB > City DB önceliğiyle iso_code çek.
    fn lookup_country(&self, ip_str: &str) -> Option<String> {
        let ip: IpAddr = ip_str.parse().ok()?;
        if let Some(reader) = &self.country {
            if let Some(cc) = reader.lookup_country_iso(ip) {
                return Some(cc);
            }
        }
        if let Some(reader) = &self.city {
            if let Some(cc) = reader.lookup_country_iso(ip) {
                return Some(cc);
            }
        }
        None
    }

    /// City DB'den latitude.
    fn lookup_latitude(&self, ip_str: &str) -> Option<f64> {
        let ip: IpAddr = ip_str.parse().ok()?;
        self.city.as_ref()?.lookup_city(ip)?.location.latitude
    }

    /// City DB'den longitude.
    fn lookup_longitude(&self, ip_str: &str) -> Option<f64> {
        let ip: IpAddr = ip_str.parse().ok()?;
        self.city.as_ref()?.lookup_city(ip)?.location.longitude
    }
}

fn env_truthy(env_name: &str) -> bool {
    matches!(
        std::env::var(env_name).ok().as_deref(),
        Some("1" | "true" | "TRUE" | "True" | "yes" | "YES" | "on" | "ON")
    )
}

fn open_env_db(env_name: &str, use_mmap: bool) -> Option<DbReader> {
    let path = std::env::var(env_name).ok()?;
    if use_mmap {
        // SAFETY: dosya runtime'da değişmiyorsa mmap güvenlidir. MMDB
        // dosyaları immutable mount edilir; canlı modifiye senaryosunda
        // `RUSTRINO_GEOIP_USE_MMAP` kapatılmalı.
        match unsafe { Reader::open_mmap(&path) } {
            Ok(r) => {
                info!(env = env_name, path = %path, mode = "mmap", "GeoIP MMDB açıldı");
                Some(DbReader::Mmap(r))
            }
            Err(e) => {
                warn!(env = env_name, path = %path, mode = "mmap", error = ?e,
                    "GeoIP MMDB mmap açılamadı, UDF skip");
                None
            }
        }
    } else {
        match Reader::open_readfile(&path) {
            Ok(r) => {
                info!(env = env_name, path = %path, mode = "file", "GeoIP MMDB açıldı");
                Some(DbReader::File(r))
            }
            Err(e) => {
                warn!(env = env_name, path = %path, mode = "file", error = ?e,
                    "GeoIP MMDB açılamadı, UDF skip");
                None
            }
        }
    }
}

fn lookup_country_generic<S: AsRef<[u8]>>(reader: &Reader<S>, ip: IpAddr) -> Option<String> {
    let res = reader.lookup(ip).ok()?;
    let r: Option<geoip2::Country> = res.decode().ok()?;
    r?.country.iso_code.map(str::to_string)
}

fn lookup_city_generic<S: AsRef<[u8]>>(reader: &Reader<S>, ip: IpAddr) -> Option<geoip2::City<'_>> {
    let res = reader.lookup(ip).ok()?;
    res.decode().ok().flatten()
}

#[derive(Debug)]
pub struct IpToCountryUdf {
    signature: Signature,
    reader: Arc<GeoIpReader>,
}

impl IpToCountryUdf {
    pub fn new(reader: Arc<GeoIpReader>) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            reader,
        }
    }
}

// DataFusion 53 `ScalarUDFImpl: DynEq + DynHash` istiyor; Reader<Vec<u8>>
// PartialEq/Hash impl etmediği için pointer-eşitliğine indirgenmiş manuel
// impl. UDF instance'ları planning'de identity ile karşılaştırılır
// (aynı reader = aynı UDF).
impl PartialEq for IpToCountryUdf {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reader, &other.reader) && self.signature == other.signature
    }
}
impl Eq for IpToCountryUdf {}
impl std::hash::Hash for IpToCountryUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.reader) as usize).hash(state);
        self.signature.hash(state);
    }
}

impl ScalarUDFImpl for IpToCountryUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "ip_to_country"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arr = single_string_arg(&args)?;
        let mut b = StringBuilder::with_capacity(arr.len(), arr.len() * 3);
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
                continue;
            }
            match self.reader.lookup_country(arr.value(i)) {
                Some(cc) => b.append_value(cc),
                None => b.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(b.finish()) as ArrayRef))
    }
}

#[derive(Debug)]
pub struct IpToLatitudeUdf {
    signature: Signature,
    reader: Arc<GeoIpReader>,
}

impl IpToLatitudeUdf {
    pub fn new(reader: Arc<GeoIpReader>) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            reader,
        }
    }
}

impl PartialEq for IpToLatitudeUdf {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reader, &other.reader) && self.signature == other.signature
    }
}
impl Eq for IpToLatitudeUdf {}
impl std::hash::Hash for IpToLatitudeUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.reader) as usize).hash(state);
        self.signature.hash(state);
    }
}

impl ScalarUDFImpl for IpToLatitudeUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "ip_to_latitude"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Float64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arr = single_string_arg(&args)?;
        let mut b = Float64Builder::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
                continue;
            }
            match self.reader.lookup_latitude(arr.value(i)) {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(b.finish()) as ArrayRef))
    }
}

#[derive(Debug)]
pub struct IpToLongitudeUdf {
    signature: Signature,
    reader: Arc<GeoIpReader>,
}

impl IpToLongitudeUdf {
    pub fn new(reader: Arc<GeoIpReader>) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            reader,
        }
    }
}

impl PartialEq for IpToLongitudeUdf {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reader, &other.reader) && self.signature == other.signature
    }
}
impl Eq for IpToLongitudeUdf {}
impl std::hash::Hash for IpToLongitudeUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.reader) as usize).hash(state);
        self.signature.hash(state);
    }
}

impl ScalarUDFImpl for IpToLongitudeUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "ip_to_longitude"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Float64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arr = single_string_arg(&args)?;
        let mut b = Float64Builder::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
                continue;
            }
            match self.reader.lookup_longitude(arr.value(i)) {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(b.finish()) as ArrayRef))
    }
}

fn single_string_arg(args: &ScalarFunctionArgs) -> DfResult<StringArray> {
    if args.args.len() != 1 {
        return exec_err!(
            "UDF tek argüman bekliyor (Utf8 IP), {} verildi",
            args.args.len()
        );
    }
    let arr = match &args.args[0] {
        ColumnarValue::Array(a) => a.clone(),
        ColumnarValue::Scalar(s) => s.to_array_of_size(args.number_rows)?,
    };
    arr.as_any()
        .downcast_ref::<StringArray>()
        .cloned()
        .ok_or_else(|| DataFusionError::Execution("UDF: argüman Utf8 olmalı".into()))
}

/// Env değişkenlerinden GeoIP reader'ları aç ve `ip_to_country` /
/// `ip_to_latitude` / `ip_to_longitude` UDF'lerini kayıt et.
///
/// Hiç MMDB yüklenememişse hiçbir UDF kayıtlanmaz, info log'u atılır ve
/// `Ok(())` döner — server hatasız ayağa kalkar (UDF'ler kullanılırsa
/// "no such function" planlama hatası dönecek).
pub fn register_geoip_udfs(ctx: &SessionContext) -> anyhow::Result<()> {
    let reader = Arc::new(GeoIpReader::from_env());
    if reader.is_empty() {
        info!(
            country_env = ENV_COUNTRY_DB,
            city_env = ENV_CITY_DB,
            "GeoIP env'leri set değil veya MMDB açılamadı — UDF kayıtları skip"
        );
        return Ok(());
    }
    ctx.register_udf(ScalarUDF::from(IpToCountryUdf::new(reader.clone())));
    ctx.register_udf(ScalarUDF::from(IpToLatitudeUdf::new(reader.clone())));
    ctx.register_udf(ScalarUDF::from(IpToLongitudeUdf::new(reader)));
    info!("GeoIP UDF'leri kaydedildi: ip_to_country, ip_to_latitude, ip_to_longitude");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Boş reader ile lookup'ların panik etmediğini ve null döndüğünü kanıtla.
    #[test]
    fn empty_reader_yields_null() {
        let r = GeoIpReader::default();
        assert!(r.is_empty());
        assert!(r.lookup_country("8.8.8.8").is_none());
        assert!(r.lookup_latitude("8.8.8.8").is_none());
        assert!(r.lookup_longitude("8.8.8.8").is_none());
    }

    #[test]
    fn invalid_ip_string_is_none() {
        let r = GeoIpReader::default();
        assert!(r.lookup_country("not-an-ip").is_none());
    }

    #[test]
    fn env_truthy_recognizes_common_truthy_values() {
        // RUSTRINO_GEOIP_USE_MMAP env var için truthy parse'ı.
        const KEY: &str = "RUSTRINO_TEST_GEOIP_TRUTHY";
        // SAFETY: testler tek-thread `cargo test --lib` davranışına
        // güvenir; ayrı bir env var name kullandığımız için yarış yok.
        for v in ["1", "true", "TRUE", "True", "yes", "ON"] {
            unsafe { std::env::set_var(KEY, v) };
            assert!(env_truthy(KEY), "expected truthy for `{v}`");
        }
        for v in ["0", "false", "off", "no", ""] {
            unsafe { std::env::set_var(KEY, v) };
            assert!(!env_truthy(KEY), "expected falsy for `{v}`");
        }
        unsafe { std::env::remove_var(KEY) };
        assert!(!env_truthy(KEY), "missing env → false");
    }
}
