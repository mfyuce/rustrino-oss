wit_bindgen::generate!({
    world: "rustrino",
    path: "../../wit",
    generate_all,
});

use exports::wasi::http::incoming_handler::{Guest, IncomingRequest, ResponseOutparam};
use wasi::http::types::{Fields, OutgoingBody, OutgoingResponse, Method};
use wasi::io::streams::StreamError;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::arrow::json::ArrayWriter;
use std::sync::Arc;
use once_cell::sync::Lazy;

struct RustrinoWasm;

static CTX: Lazy<Arc<SessionContext>> = Lazy::new(|| {
    eprintln!("[rustrino-wasm] Initializing SessionContext...");
    let cfg = SessionConfig::new()
        .with_information_schema(true)
        .with_default_catalog_and_schema("rustrino", "public")
        .with_target_partitions(1);
    let ctx = Arc::new(SessionContext::new_with_config(cfg));

    let mut registry = rustrino_core::ConnectorRegistry::new();
    registry.add_builder(Box::new(rustrino_connector_csv::CsvBuilder));

    let conn_dir = std::env::var("RUSTRINO_CONN_DIR").unwrap_or_else(|_| "/conf/connectors".to_string());
    eprintln!("[rustrino-wasm] RUSTRINO_CONN_DIR = {}", conn_dir);

    match std::fs::read_dir(&conn_dir) {
        Ok(entries) => {
            for entry in entries {
                if let Ok(e) = entry {
                    eprintln!("[rustrino-wasm] Found file: {:?}", e.path());
                }
            }
        }
        Err(e) => {
            eprintln!("[rustrino-wasm] Failed to read directory {}: {:?}", conn_dir, e);
        }
    }

    match rustrino_core::load_connectors_dir(&conn_dir) {
        Ok(configs) => {
            eprintln!("[rustrino-wasm] Loaded {} connector configs", configs.len());
            if let Err(e) = registry.instantiate(&configs) {
                eprintln!("[rustrino-wasm] Failed to instantiate connectors: {:?}", e);
            }
            if let Err(e) = futures::executor::block_on(registry.register_all(&ctx)) {
                eprintln!("[rustrino-wasm] Failed to register connectors: {:?}", e);
            }
        }
        Err(e) => {
            eprintln!("[rustrino-wasm] load_connectors_dir failed: {:?}", e);
        }
    }

    ctx
});

impl Guest for RustrinoWasm {
    fn handle(request: IncomingRequest, response_out: ResponseOutparam) {
        let path = request.path_with_query().unwrap_or_default();
        let method = request.method();

        let response = match (&method, path.as_str()) {
            (Method::Get, "/healthz") => {
                make_response(200, b"ok\n".to_vec())
            }
            (Method::Post, "/query") => {
                match read_body_string(request) {
                    Ok(sql) => {
                        match run_query(&sql) {
                            Ok(json_result) => make_response(200, json_result),
                            Err(err_msg) => make_response(400, err_msg.into_bytes()),
                        }
                    }
                    Err(err) => make_response(400, format!("Failed to read request body: {}\n", err).into_bytes()),
                }
            }
            _ => {
                make_response(404, b"Not Found\n".to_vec())
            }
        };

        ResponseOutparam::set(response_out, Ok(response));
    }
}

fn read_body_string(request: IncomingRequest) -> Result<String, String> {
    let body = request.consume().map_err(|_| "Failed to consume request body".to_string())?;
    let stream = body.stream().map_err(|_| "Failed to open request body stream".to_string())?;
    
    let mut data = Vec::new();
    loop {
        match stream.read(1024 * 64) {
            Ok(bytes) => {
                if bytes.is_empty() {
                    break;
                }
                data.extend(bytes);
            }
            Err(StreamError::Closed) => {
                break;
            }
            Err(e) => {
                return Err(format!("Stream error: {:?}", e));
            }
        }
    }
    drop(stream);
    let _ = wasi::http::types::IncomingBody::finish(body);

    String::from_utf8(data).map_err(|e| format!("Invalid UTF-8: {}", e))
}

fn make_response(status: u16, content: Vec<u8>) -> OutgoingResponse {
    let headers = Fields::new();
    let _ = headers.append(&"content-type".to_string(), &"application/json".to_string().into_bytes());

    let response = OutgoingResponse::new(headers);
    let _ = response.set_status_code(status);

    let body = response.body().unwrap();
    let stream = body.write().unwrap();
    let _ = stream.blocking_write_and_flush(&content);
    drop(stream);
    
    let _ = OutgoingBody::finish(body, None);
    response
}

fn run_query(sql: &str) -> Result<Vec<u8>, String> {
    let ctx = Lazy::force(&CTX);
    
    let batches = futures::executor::block_on(async {
        let df = ctx.sql(sql).await.map_err(|e| e.to_string())?;
        df.collect().await.map_err(|e| e.to_string())
    })?;

    let mut buf = Vec::new();
    {
        let mut writer = ArrayWriter::new(&mut buf);
        let refs: Vec<&datafusion::arrow::array::RecordBatch> = batches.iter().collect();
        writer.write_batches(&refs).map_err(|e| e.to_string())?;
        writer.finish().map_err(|e| e.to_string())?;
    }
    Ok(buf)
}

export!(RustrinoWasm);
