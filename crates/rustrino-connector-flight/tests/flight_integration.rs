//! Arrow Flight SQL connector integration tests.
//!
//! Gerçek bir Flight server gerektirmez — in-process minimal FlightSQL sunucu
//! ayağa kaldırılır. Test akışı:
//!   1. TcpListener rasgele port seçer
//!   2. Minimal FlightSqlService: get_tables + execute + do_get
//!   3. FlightBuilder ile connector oluşturulur, DataFusion SessionContext'e register edilir
//!   4. SQL sorgulanır, sonuçlar doğrulanır

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    CommandGetTables, CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    Ticket,
};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use futures::{stream, Stream, TryStreamExt};
use prost::Message;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status, Streaming};

use rustrino_connector_flight::FlightBuilder;
use rustrino_core::{ConnectorBuilder, ConnectorConfig};

type BoxFlightStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;
type BoxHandshakeStream =
    Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send + 'static>>;

// Minimal in-process Flight SQL server.
// Tek şema (myschema), tek tablo (test_table), iki satır: id=1/Alice, id=2/Bob.
struct TestFlightSqlServer;

impl TestFlightSqlServer {
    fn tables_batch() -> RecordBatch {
        // GetTables yanıtı: catalog_name, db_schema_name, table_name, table_type
        let schema = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
                Arc::new(StringArray::from(vec!["myschema"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["test_table"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["TABLE"])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn data_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["Alice", "Bob"])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn batch_to_stream(batch: RecordBatch) -> BoxFlightStream {
        let schema = batch.schema();
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(stream::iter(vec![Ok(batch)]))
            .map_err(|e| Status::internal(e.to_string()));
        Box::pin(stream)
    }
}

#[async_trait]
impl FlightSqlService for TestFlightSqlServer {
    type FlightService = Self;
    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<BoxHandshakeStream>, Status> {
        let resp = HandshakeResponse {
            protocol_version: 0,
            payload: b"test_token".to_vec().into(),
        };
        Ok(Response::new(Box::pin(stream::once(
            async move { Ok(resp) },
        ))))
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        _req: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let info = FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(ticket));
        Ok(Response::new(info))
    }

    async fn do_get_tables(
        &self,
        _query: CommandGetTables,
        _req: Request<Ticket>,
    ) -> Result<Response<BoxFlightStream>, Status> {
        Ok(Response::new(Self::batch_to_stream(Self::tables_batch())))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _req: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let handle = TicketStatementQuery {
            statement_handle: query.query.into_bytes().into(),
        };
        let ticket = Ticket::new(handle.as_any().encode_to_vec());
        let info = FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(ticket));
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        _ticket: TicketStatementQuery,
        _req: Request<Ticket>,
    ) -> Result<Response<BoxFlightStream>, Status> {
        Ok(Response::new(Self::batch_to_stream(Self::data_batch())))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

async fn start_test_server() -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();

    let svc = FlightServiceServer::new(TestFlightSqlServer);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async move {
                    rx.await.ok();
                },
            )
            .await
            .ok();
    });

    (addr, tx)
}

fn make_config(catalog: &str, url: &str) -> ConnectorConfig {
    ConnectorConfig {
        critical: false,
        catalog: catalog.to_string(),
        kind: "flight".to_string(),
        options: serde_json::json!({ "url": url }),
        source_path: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_discovers_table() {
    let (addr, _shutdown) = start_test_server().await;
    let url = format!("http://{addr}");

    let connector = FlightBuilder
        .build(&make_config("test_flight", &url))
        .unwrap();
    let ctx = SessionContext::new();
    connector.register(&ctx).await.unwrap();

    let catalog = ctx.catalog("test_flight").expect("catalog bulunamadı");
    let schema = catalog.schema("myschema").expect("schema bulunamadı");
    assert!(
        schema.table_names().contains(&"test_table".to_string()),
        "test_table bekleniyor, mevcut: {:?}",
        schema.table_names()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_select_returns_rows() {
    let (addr, _shutdown) = start_test_server().await;
    let url = format!("http://{addr}");

    let connector = FlightBuilder
        .build(&make_config("test_flight", &url))
        .unwrap();
    let ctx = SessionContext::new();
    connector.register(&ctx).await.unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM test_flight.myschema.test_table ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "2 satır bekleniyor");

    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 1);
    assert_eq!(ids.value(1), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_without_auth() {
    let (addr, _shutdown) = start_test_server().await;
    let url = format!("http://{addr}");

    // username/password olmadan — bağlantı kurulmalı
    let connector = FlightBuilder.build(&make_config("no_auth", &url)).unwrap();
    let ctx = SessionContext::new();
    connector.register(&ctx).await.unwrap();

    assert!(ctx.catalog("no_auth").is_some(), "catalog kaydedilmeli");
}
