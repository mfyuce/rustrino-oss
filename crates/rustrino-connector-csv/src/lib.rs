//! rustrino-connector-csv: local CSV files as a SQL catalog.
//!
//! Yapılandırma JSON'undaki `path` (bir dizin) altındaki tüm `*.csv`
//! dosyaları, DataFusion'un native `ListingTable` provider'ı üzerinden
//! `<catalog>.public.<filename_without_ext>` 3-parça SQL path'iyle
//! sorgulanabilir hale getirilir. Network bağımlılığı yok; uzak ağa
//! erişimi olmayan edge / RPi / VNF deployment'larında federasyon
//! öğesi olarak kullanılır.
//!
//! Örnek config (`conf/connectors/csv_sensors.json`):
//!
//! ```json
//! {
//!   "kind": "csv",
//!   "catalog": "data",
//!   "options": {
//!     "path": "/var/lib/sensors",
//!     "has_header": true,
//!     "delimiter": ","
//!   }
//! }
//! ```
//!
//! `/var/lib/sensors/temp.csv` ve `/var/lib/sensors/humidity.csv` varsa
//! sorgu örneği:
//!
//! ```text
//! SELECT t.device_id, t.value AS temp_c, h.value AS rh_pct
//! FROM   data.public.temp t
//! JOIN   data.public.humidity h
//!   ON   t.device_id = h.device_id AND t.ts = h.ts;
//! ```

pub mod connector;

pub use connector::{CsvBuilder, CsvConnector};

pub const NAME: &str = "rustrino-connector-csv";
