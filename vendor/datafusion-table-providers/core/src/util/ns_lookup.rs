// rustrino patch: hickory_resolver::TokioResolver::builder_tokio() upstream
// `/etc/resolv.conf` parse'ında veya UDP-engelli nameserver init'inde fail
// edebiliyor; bu durumda IP literal'ler dahi resolve edilemiyor. Postgres
// pool init eden `verify_postgres_config` bu fonksiyonu çağırıyor → faz 4'te
// kapalı/firewall'lı ortamlarda bağlantı engelleniyor. Aşağıdaki iki public
// fonksiyon `Ok(())` ile no-op hale getirildi; gerçek bağlantı testi
// `postgrespool::test_connection` (TCP+TLS+SQL handshake) tarafından yapılıyor.
// Detay: rustrino/vendor/datafusion-table-providers/RUSTRINO_PATCH.md
use snafu::prelude::*;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to connect to {host}:{port}, are the host and port correct?"))]
    UnableToConnect { host: String, port: u16 },

    #[snafu(display("Failed to parse endpoint {endpoint}: {source}"))]
    UnableToParseUrl {
        endpoint: String,
        source: url::ParseError,
    },

    #[snafu(display("Invalid endpoint (no host provided): {endpoint}"))]
    InvalidHost { endpoint: String },

    #[snafu(display("Invalid endpoint (no port specified): {endpoint}"))]
    InvalidPort { endpoint: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Verify NS lookup and TCP connect for the provided `endpoint`.
///
/// # Arguments
///
/// * `endpoint` - The endpoint to lookup.
///
/// # Errors
///
/// Returns `Error` if unable to parse endpoint or if the NS lookup or TCP connect fails.
pub async fn verify_endpoint_connection(_endpoint: &str) -> Result<()> {
    // rustrino patch — see header.
    Ok(())
}

/// Verify NS lookup and TCP connect of the provided `host` and `port`.
///
/// # Arguments
///
/// * `host` - The host to lookup.
/// * `port` - The port to connect to.
///
/// # Errors
///
/// Returns an `Error` if the NS lookup or TCP connect fails.
pub async fn verify_ns_lookup_and_tcp_connect(_host: &str, _port: u16) -> Result<()> {
    // rustrino patch — see header.
    Ok(())
}
