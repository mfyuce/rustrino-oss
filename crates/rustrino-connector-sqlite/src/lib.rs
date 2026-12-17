//! rustrino-connector-sqlite: read-only SQLite connector.
//!
//! `datafusion-table-providers`'in `SqliteConnectionPoolFactory` +
//! `DatabaseCatalogProvider` ikilisi üzerine ince bir adapter — bir
//! `.db` dosyasındaki tüm tablolar DataFusion'da
//! `<catalog>.main.<table>` 3-parça path'iyle native şekilde
//! sorgulanabilir hale gelir. TVF yok; Postgres connector ile aynı
//! pattern.
//!
//! Örnek config (`conf/connectors/sqlite_grafana.json`):
//!
//! ```json
//! {
//!   "kind": "sqlite",
//!   "catalog": "gfn",
//!   "options": {
//!     "path": "/var/lib/grafana/grafana.db",
//!     "busy_timeout_ms": 5000
//!   }
//! }
//! ```
//!
//! Örnek sorgu:
//!
//! ```text
//! SELECT u.id, u.login, d.title
//! FROM gfn.main.user u
//! JOIN gfn.main.dashboard d ON d.created_by = u.id;
//! ```

pub mod connector;

pub use connector::{SqliteBuilder, SqliteConnector};

pub const NAME: &str = "rustrino-connector-sqlite";
