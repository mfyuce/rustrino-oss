//! Server integration testleri için ortak harness.
//!
//! Hem `server_e2e.rs` (fonksiyonel) hem `stress.rs` (concurrent yük)
//! hem `openapi_e2e.rs` (mockito-driven connector) aynı `Harness`'tan
//! yararlanır — alt-process spawn, ephemeral port, `/healthz` polling
//! ve Drop=kill aynı semantikle. Cargo `tests/common/mod.rs` deseni:
//! `mod common;` ile her test dosyasında manuel bağlanır (cargo bu
//! dosyayı integration test olarak çalıştırmaz). Cargo bu modülü her
//! test binary'sine ayrı ayrı derlediği için bir dosyanın kullanmadığı
//! item'lar dead_code uyarısı verir → `#[allow(dead_code)]`.

#![allow(dead_code)]

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Test fixture — `rustrino` binary'sini lifecycle'lı tutar.
pub struct Harness {
    child: Option<Child>,
    pub http_port: u16,
    pub pg_port: u16,
    /// Tempdir handle'ı drop'ta silinmesin diye burada tutuluyor.
    _conn_dir: tempfile::TempDir,
}

impl Harness {
    /// Yeni bir alt-process başlatır ve `/healthz` 200 dönene kadar bekler.
    /// Connector dir boş tempdir — yalnızca built-in özellikler test edilir.
    pub async fn start() -> Self {
        let conn_dir = tempfile::tempdir().expect("tempdir");
        Self::start_with_connector_dir(conn_dir).await
    }

    /// Caller'ın hazırladığı connector dir ile başlatır — tempdir
    /// içinde önceden `<name>.json` config'leri yazılı olabilir.
    /// Tempdir handle'ı Harness'ın ömrü boyunca tutulur (Drop'ta silinir).
    pub async fn start_with_connector_dir(conn_dir: tempfile::TempDir) -> Self {
        Self::start_with_env(conn_dir, &[]).await
    }

    /// Ek env değişkenleriyle başlatır (örn. `RUSTRINO_QUERY_TIMEOUT_SECS`
    /// gibi feature flag'ler). Default'ları (HTTP_ADDR, PG_ADDR, CONN_DIR,
    /// RUST_LOG) ezmez.
    pub async fn start_with_env(conn_dir: tempfile::TempDir, extra_env: &[(&str, &str)]) -> Self {
        // `pick_free_port` binds, reads the port and releases it, so two
        // parallel harnesses (or any other process) can race for the same
        // port and the loser exits at once ("address in use"). Only an EARLY
        // EXIT is retried, with fresh ports; a healthz timeout or a server
        // that stays up but never gets ready still fails the test at once.
        const ATTEMPTS: usize = 5;
        let mut conn_dir = Some(conn_dir);
        for attempt in 1..=ATTEMPTS {
            let http_port = pick_free_port();
            let pg_port = pick_free_port();

            let bin = env!("CARGO_BIN_EXE_rustrino");
            let mut cmd = Command::new(bin);
            cmd.arg("serve")
                .env("RUSTRINO_HTTP_ADDR", format!("127.0.0.1:{http_port}"))
                .env("RUSTRINO_PG_ADDR", format!("127.0.0.1:{pg_port}"))
                .env(
                    "RUSTRINO_CONN_DIR",
                    conn_dir.as_ref().expect("conn_dir").path(),
                )
                .env("RUST_LOG", "warn")
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            for (k, v) in extra_env {
                cmd.env(k, v);
            }
            let child = cmd.spawn().expect("spawn rustrino");

            let mut harness = Harness {
                child: Some(child),
                http_port,
                pg_port,
                _conn_dir: conn_dir.take().expect("conn_dir"),
            };
            match harness.wait_ready().await {
                Ok(()) => return harness,
                Err(status) if attempt < ATTEMPTS => {
                    eprintln!(
                        "harness: rustrino exited early ({status}) on attempt {attempt}/{ATTEMPTS}, retrying with new ports"
                    );
                    // Drop kills/reaps the dead child; keep the tempdir for the next try.
                    conn_dir = Some(std::mem::replace(
                        &mut harness._conn_dir,
                        tempfile::tempdir().expect("tempdir"),
                    ));
                }
                Err(status) => panic!("rustrino exited erken: {status} ({ATTEMPTS} attempts)"),
            }
        }
        unreachable!()
    }

    /// `Err(exit status)` if the child exited before `/healthz` answered;
    /// panics on the 30 s healthz timeout.
    async fn wait_ready(&mut self) -> Result<(), std::process::ExitStatus> {
        let url = format!("http://127.0.0.1:{}/healthz", self.http_port);
        let deadline = Instant::now() + Duration::from_secs(30);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("reqwest");

        loop {
            if let Some(child) = self.child.as_mut() {
                if let Some(status) = child.try_wait().expect("try_wait") {
                    return Err(status);
                }
            }
            if let Ok(resp) = client.get(&url).send().await {
                if resp.status().is_success() {
                    return Ok(());
                }
            }
            if Instant::now() > deadline {
                panic!("/healthz 30s içinde 200 vermedi (port {})", self.http_port);
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    pub fn http_url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{}", self.http_port, path)
    }

    /// OS pid of the server process (None once it was killed).
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(|c| c.id())
    }

    pub fn pg_conn_str(&self) -> String {
        format!(
            "host=127.0.0.1 port={} user=postgres dbname=rustrino",
            self.pg_port
        )
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// utime + stime of a process in clock ticks (Linux `/proc/<pid>/stat`;
/// USER_HZ is 100 on every mainstream Linux). `None` if unreadable.
#[cfg(target_os = "linux")]
pub fn process_cpu_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // `comm` may contain spaces and parentheses: the fields after the LAST
    // ')' start at `state` (field 3), so utime/stime (fields 14/15) are 11/12.
    let rest = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(utime + stime)
}

/// `127.0.0.1:0`'a bind ederek kernel'in atadığı port'u döner; listener
/// drop edilir. Bind→spawn arası küçük race penceresi var ama pratikte
/// testler için yeterli.
pub fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local_addr").port()
}

/// Bind eder ve `accept()`'leri arka thread'de bloklayarak gelen TCP
/// bağlantılarını sonsuza kadar açık tutar (HTTP response yazmaz) — bir
/// connector'ın upstream'ini bu porta yönlendirip gerçek, sonsuza dek
/// asılı kalan bir sorgu üretmek için (`query_timeout`/cancellation
/// testleri, hem HTTP hem pgwire tarafında).
pub fn spawn_blackhole_listener() -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole");
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        // TcpStream drop edilirse connection FIN gönderilir — client
        // read timeout yerine connection-closed alır, server timeout
        // test edilemez. Leak ile open tut.
        while let Ok((stream, _)) = listener.accept() {
            std::mem::forget(stream);
        }
    });
    (port, handle)
}

/// Raw protocol-3.0 startup handshake against the pgwire port; returns the
/// `(pid, secret_key)` pair the server advertised in `BackendKeyData`.
/// `tokio_postgres` keeps those two values private (`CancelToken` fields are
/// `pub(crate)`), so the cancel-key tests read them off the wire directly.
/// The connection is closed on return.
pub async fn pg_backend_key_data(pg_port: u16) -> (i32, i32) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", pg_port))
        .await
        .expect("connect pgwire");
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes()); // protocol 3.0
    body.extend_from_slice(b"user\0probe\0database\0rustrino\0\0");
    let mut msg = Vec::new();
    msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).await.expect("send Startup");

    let mut key = None;
    loop {
        let mut head = [0u8; 5];
        stream
            .read_exact(&mut head)
            .await
            .expect("read message head");
        let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        stream
            .read_exact(&mut payload)
            .await
            .expect("read message body");
        match head[0] {
            b'K' => {
                let pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let secret = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                key = Some((pid, secret));
            }
            b'Z' => break,
            b'E' => panic!(
                "startup ErrorResponse: {}",
                String::from_utf8_lossy(&payload)
            ),
            _ => {}
        }
    }
    key.expect("server sent ReadyForQuery without BackendKeyData")
}
