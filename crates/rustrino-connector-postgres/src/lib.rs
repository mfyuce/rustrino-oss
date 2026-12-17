//! rustrino-connector-postgres: Postgres connector.
//!
//! `datafusion-table-providers` crate'inin `PostgresConnectionPool` +
//! `DatabaseCatalogProvider` ikilisi üzerine ince bir adapter — tüm Postgres
//! veritabanı schema'ları DataFusion'da `<catalog>.<schema>.<table>` 3-parça
//! path'iyle native şekilde sorgulanabilir hale getirilir. TVF yok, fake
//! prefix yok; multi-source sorgu örneği:
//!
//! ```text
//! SELECT u.id, u.name, a.dst_ip
//! FROM pg.public.users u
//! JOIN qw_agg('conntrack_nat', '...', '2026-01-01', '2026-01-02') a
//!   ON a.src_ip = u.last_ip;
//! ```

pub mod connector;

pub use connector::{PostgresBuilder, PostgresConnector};

pub const NAME: &str = "rustrino-connector-postgres";
