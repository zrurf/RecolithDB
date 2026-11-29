use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use prost::Message;
use recolith_backend::StorageBackend;
use recolith_protocol::batch::{BatchLimits, decode_batch};
use recolith_protocol::compression::CompressionAlgorithm;
use recolith_protocol::error::ProtocolError;
use recolith_protocol::frame::{
    FrameCodec, FrameHeader, HEADER_LEN, PayloadEncoding, VERSION_MAJOR, VERSION_MINOR,
};
use recolith_protocol::messages::{
    AggregateRequest, AuthMethod, AuthResult, BackupRequest, BucketDeleteRequest, BucketGetRequest,
    BucketPutRequest, BucketScanRequest, CatalogAlterRequest, CatalogApplyRequest,
    CatalogDropRequest, ClusterRequest, DescribeCollectionRequest, DocumentDeleteRequest,
    DocumentGetRequest, DocumentPutRequest, ErrorResponse, ExplainRequest, GoAway, HelloRequest,
    PingRequest, PingResponse, QueryChunk, QueryRequest, QueryStreamRequest,
    ReplicationCursorRequest, ReplicationFetchRequest, ReplicationPushRequest,
    ReplicationReportRequest, SecurityMode, WelcomeResponse, WorkflowCancelRequest,
    WorkflowListRequest, WorkflowResolveRequest, WorkflowStartRequest, WorkflowStatusRequest,
    compression_bit, feature, opcode, status,
};
use recolith_security::{Principal, unix_seconds};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::document::{DocumentStore, LeaderResolution};
use crate::metrics::ServerMetrics;
use crate::net::{SERVER_VERSION, ServerConfig};
use crate::observability::{hex, opcode_name, should_log_slow};

use super::operations::{self, OperationDiagnostics, OperationError, OperationResponse};

const DEFAULT_STREAM_CHUNK: u32 = 100;
const MAX_STREAM_CHUNK: u32 = 1_000;

/// Resolves the current write-forwarding target.
///
/// The catalog leader's advertised address wins when the local catalog
/// resolves one. [`LeaderResolution::Local`] returns `None`: this backend
/// leads the catalog's replica sets, so requests apply locally instead of
/// being forwarded to a configured — possibly stale — endpoint. With no
/// catalog guidance the configured static endpoint is used.
fn proxy_target<B: StorageBackend>(
    store: &DocumentStore<B>,
    config: &ServerConfig,
) -> Option<String> {
    match store.resolve_leader() {
        Ok(LeaderResolution::Remote { address, .. }) => Some(address),
        Ok(LeaderResolution::Local) => None,
        Ok(LeaderResolution::Unknown) | Err(_) => config.leader_proxy.clone(),
    }
}

/// Logs one operation that exceeded the configured slow threshold.
fn log_slow_operation(
    config: &ServerConfig,
    opcode: u16,
    request_id: u64,
    elapsed: Duration,
    status: u16,
    diagnostics: &OperationDiagnostics,
) {
    if !should_log_slow(config.slow_query_threshold_ms, opcode, elapsed) {
        return;
    }
    tracing::warn!(
        operation = opcode_name(opcode),
        request_id,
        duration_ms = elapsed.as_millis() as u64,
        status,
        collection = diagnostics.collection.map(|id| id.get()),
        partition = diagnostics.partition,
        trace_id = %hex(&diagnostics.trace_id),
        "slow operation"
    );
}

pub(crate) async fn run<B: StorageBackend, S: AsyncRead + AsyncWrite + Unpin + Send>(
    mut stream: S,
    peer: SocketAddr,
    config: Arc<ServerConfig>,
    store: Arc<DocumentStore<B>>,
    security: SecurityMode,
) -> Result<(), SessionError> {
    let plain = FrameCodec::new(
        CompressionAlgorithm::None,
        0,
        config.max_frame_size,
        config.max_decompressed_size,
    )?;

    let Some((hello_header, hello_payload)) =
        read_frame(&mut stream, config.max_frame_size).await?
    else {
        return Ok(());
    };
    if hello_header.opcode() != opcode::HELLO || hello_header.request_id() == 0 {
        send_error(
            &mut stream,
            &plain,
            &config.metrics,
            hello_header.request_id(),
            status::INVALID_REQUEST,
            "first frame must be a HELLO request with a non-zero request ID",
        )
        .await?;
        return Ok(());
    }

    let hello = match HelloRequest::decode(hello_payload.as_slice()) {
        Ok(hello) => hello,
        Err(_) => {
            send_error(
                &mut stream,
                &plain,
                &config.metrics,
                hello_header.request_id(),
                status::INVALID_REQUEST,
                "malformed HELLO payload",
            )
            .await?;
            return Ok(());
        }
    };
    if !version_supported(&hello) {
        send_error(
            &mut stream,
            &plain,
            &config.metrics,
            hello_header.request_id(),
            status::PROTOCOL_VERSION,
            "no mutually supported protocol version",
        )
        .await?;
        return Ok(());
    }
    let principal = match authenticate(&hello, &config, peer, security) {
        Ok(principal) => principal,
        Err((code, message)) => {
            send_error(
                &mut stream,
                &plain,
                &config.metrics,
                hello_header.request_id(),
                code,
                &message,
            )
            .await?;
            return Ok(());
        }
    };

    let algorithm = select_compression(&hello);
    let threshold = select_threshold(&hello, &config);
    let max_frame_size = negotiated_max_frame(&hello, &config);
    let max_batch_subframes =
        negotiated_limit(hello.max_batch_subframes, config.max_batch_subframes);
    let max_batch_bytes = negotiated_limit(hello.max_batch_bytes, config.max_batch_bytes);
    let codec = FrameCodec::new(
        algorithm,
        threshold,
        max_frame_size,
        config.max_decompressed_size,
    )?;

    let welcome = WelcomeResponse {
        protocol_major: u32::from(VERSION_MAJOR),
        protocol_minor: u32::from(VERSION_MINOR),
        server_version: SERVER_VERSION.to_owned(),
        session_id: session_id(),
        auth_result: AuthResult::Ok as i32,
        features: feature::BATCH
            | feature::DOCUMENT_READ
            | feature::DOCUMENT_WRITE
            | feature::QUERY
            | feature::IDEMPOTENCY
            | feature::CATALOG_DESCRIBE
            | feature::CATALOG_WRITE
            | feature::STREAMING
            | feature::EXPLAIN
            | feature::AGGREGATE
            | feature::BACKUP
            | feature::DOCUMENT_DELETE
            | feature::TTL
            | feature::WORKFLOW
            | feature::BUCKET_OPS
            | feature::CLUSTER_TOPOLOGY
            | feature::REPLICATION,
        max_frame_size: u32::try_from(max_frame_size).unwrap_or(u32::MAX),
        max_batch_subframes: u32::try_from(max_batch_subframes).unwrap_or(u32::MAX),
        max_batch_bytes: u32::try_from(max_batch_bytes).unwrap_or(u32::MAX),
        compression_algorithm: u32::from(algorithm.as_wire()),
        compression_threshold: u32::try_from(threshold).unwrap_or(u32::MAX),
        max_decompressed_size: u32::try_from(config.max_decompressed_size).unwrap_or(u32::MAX),
        selected_encoding: recolith_protocol::messages::encoding_bit::PROTOBUF,
        catalog_generation: store.catalog_generation().get(),
        server_time_unix_micros: operations::now_micros(),
        security: security as i32,
    };
    let welcome_header =
        FrameHeader::new(opcode::WELCOME, hello_header.request_id()).as_response(status::OK);
    write_frame(
        &mut stream,
        &plain,
        &welcome_header,
        &welcome.encode_to_vec(),
    )
    .await?;

    let limits = BatchLimits {
        max_subframes: max_batch_subframes,
        max_bytes: max_batch_bytes,
    };
    loop {
        let Some((header, payload)) = read_frame(&mut stream, max_frame_size).await? else {
            break;
        };
        if principal.is_expired(unix_seconds()) {
            send_error(
                &mut stream,
                &codec,
                &config.metrics,
                header.request_id(),
                status::AUTH_FAILED,
                "token expired",
            )
            .await?;
            break;
        }
        if let (Some(auth), Some(fingerprint)) = (config.auth.as_deref(), principal.fingerprint())
            && auth.is_revoked(fingerprint)
        {
            send_error(
                &mut stream,
                &codec,
                &config.metrics,
                header.request_id(),
                status::AUTH_FAILED,
                "token revoked",
            )
            .await?;
            break;
        }
        if header.is_response() || header.status() != 0 || header.stream_id() != 0 {
            send_error(
                &mut stream,
                &codec,
                &config.metrics,
                header.request_id(),
                status::INVALID_REQUEST,
                "invalid request frame",
            )
            .await?;
            continue;
        }
        if header.encoding() != Some(PayloadEncoding::Protobuf) {
            send_error(
                &mut stream,
                &codec,
                &config.metrics,
                header.request_id(),
                status::UNSUPPORTED_ENCODING,
                "unsupported payload encoding",
            )
            .await?;
            continue;
        }

        let body = codec.decode(&header, &payload)?;
        let proxy_body = body.clone();
        if header.opcode() != opcode::BATCH {
            config.metrics.request(header.opcode());
        }
        // Catalog write forwarding: followers forward catalog changes to the
        // leader before local processing, keeping the leader as the single
        // catalog authority. Forwarding stays opt-in through the configured
        // proxy endpoint; dynamic resolution only replaces the target.
        if is_catalog_write_operation(header.opcode())
            && config.leader_proxy.is_some()
            && let Some(leader) = proxy_target(&store, &config)
        {
            let proxy_started = std::time::Instant::now();
            let mut proxy_client = recolith_client::Client::connect(
                recolith_client::ClientConfig::new(leader.clone()),
            )
            .await
            .map_err(|e| {
                std::io::Error::new(std::io::ErrorKind::ConnectionRefused, e.to_string())
            })?;
            let response_body = proxy_client
                .raw_request(header.opcode(), &proxy_body)
                .await
                .map_err(|e| {
                    std::io::Error::new(std::io::ErrorKind::ConnectionRefused, e.to_string())
                })?;
            proxy_client
                .close()
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            let response_header =
                FrameHeader::new(header.opcode(), header.request_id()).as_response(status::OK);
            let frame = codec.encode(&response_header, &response_body)?;
            stream.write_all(&frame).await?;
            config
                .metrics
                .observe_latency(header.opcode(), proxy_started.elapsed());
            continue;
        }
        match header.opcode() {
            opcode::PING
            | opcode::DOC_GET
            | opcode::DOC_PUT
            | opcode::DOC_DELETE
            | opcode::QUERY
            | opcode::DESCRIBE_COLLECTION
            | opcode::EXPLAIN
            | opcode::AGGREGATE
            | opcode::BACKUP
            | opcode::WF_START
            | opcode::WF_STATUS
            | opcode::WF_CANCEL
            | opcode::WF_RESOLVE
            | opcode::WF_LIST
            | opcode::BUCKET_GET
            | opcode::BUCKET_PUT
            | opcode::BUCKET_DELETE
            | opcode::BUCKET_SCAN
            | opcode::DESCRIBE_CLUSTER
            | opcode::REPLICATE_FETCH
            | opcode::REPLICATE_REPORT
            | opcode::REPLICATE_CURSOR
            | opcode::REPLICATE_PUSH
            | opcode::CATALOG_APPLY
            | opcode::CATALOG_DROP
            | opcode::CATALOG_ALTER => {
                let started = Instant::now();
                let outcome = execute(
                    header.opcode(),
                    body,
                    Arc::clone(&store),
                    principal.clone(),
                    Arc::clone(&config.metrics),
                )
                .await;
                let elapsed = started.elapsed();
                match outcome {
                    Ok(response) => {
                        log_slow_operation(
                            &config,
                            header.opcode(),
                            header.request_id(),
                            elapsed,
                            status::OK,
                            &response.diagnostics,
                        );
                        write_operation(&mut stream, &codec, header.request_id(), response).await?;
                    }
                    Err(error)
                        if error.status() == status::FAILED_PRECONDITION
                            && is_write_operation(header.opcode())
                            && config.leader_proxy.is_some() =>
                    {
                        // Transparent write proxy: forward to the leader and
                        // return its response to the original client.
                        match proxy_target(&store, &config) {
                            Some(leader) => {
                                log_slow_operation(
                                    &config,
                                    header.opcode(),
                                    header.request_id(),
                                    elapsed,
                                    status::OK,
                                    &OperationDiagnostics::default(),
                                );
                                let mut proxy_client = recolith_client::Client::connect(
                                    recolith_client::ClientConfig::new(leader),
                                )
                                .await
                                .map_err(|e| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::ConnectionRefused,
                                        e.to_string(),
                                    )
                                })?;
                                let response_body = proxy_client
                                    .raw_request(header.opcode(), &proxy_body)
                                    .await
                                    .map_err(|e| {
                                        std::io::Error::new(
                                            std::io::ErrorKind::ConnectionRefused,
                                            e.to_string(),
                                        )
                                    })?;
                                proxy_client
                                    .close()
                                    .await
                                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                                let response_header =
                                    FrameHeader::new(header.opcode(), header.request_id())
                                        .as_response(status::OK);
                                let frame = codec.encode(&response_header, &response_body)?;
                                stream.write_all(&frame).await?;
                                config.metrics.observe_latency(header.opcode(), elapsed);
                            }
                            None => {
                                // The catalog says this backend leads every
                                // replica set while the write was still
                                // rejected; surface the original error.
                                log_slow_operation(
                                    &config,
                                    header.opcode(),
                                    header.request_id(),
                                    elapsed,
                                    error.status(),
                                    &OperationDiagnostics::default(),
                                );
                                send_error(
                                    &mut stream,
                                    &codec,
                                    &config.metrics,
                                    header.request_id(),
                                    error.status(),
                                    error.message(),
                                )
                                .await?;
                            }
                        }
                    }
                    Err(error) => {
                        log_slow_operation(
                            &config,
                            header.opcode(),
                            header.request_id(),
                            elapsed,
                            error.status(),
                            &OperationDiagnostics::default(),
                        );
                        send_error(
                            &mut stream,
                            &codec,
                            &config.metrics,
                            header.request_id(),
                            error.status(),
                            error.message(),
                        )
                        .await?;
                    }
                }
                config.metrics.observe_latency(header.opcode(), elapsed);
            }
            opcode::QUERY_STREAM => {
                handle_query_stream(
                    &mut stream,
                    &codec,
                    &header,
                    &body,
                    Arc::clone(&store),
                    principal.clone(),
                    Arc::clone(&config.metrics),
                )
                .await?;
            }
            opcode::BATCH => {
                handle_batch(
                    &mut stream,
                    &codec,
                    &header,
                    &body,
                    limits,
                    Arc::clone(&store),
                    principal.clone(),
                    Arc::clone(&config.metrics),
                )
                .await?;
            }
            opcode::GOAWAY => {
                let response = GoAway {
                    message: "server closing session".to_owned(),
                    retry_after_millis: 0,
                };
                let response_header =
                    FrameHeader::new(opcode::GOAWAY, header.request_id()).as_response(status::OK);
                write_frame(
                    &mut stream,
                    &codec,
                    &response_header,
                    &response.encode_to_vec(),
                )
                .await?;
                break;
            }
            opcode::HELLO | opcode::WELCOME | opcode::PONG | opcode::ERROR => {
                send_error(
                    &mut stream,
                    &codec,
                    &config.metrics,
                    header.request_id(),
                    status::INVALID_REQUEST,
                    "opcode is not valid for a client request",
                )
                .await?;
            }
            _ => {
                send_error(
                    &mut stream,
                    &codec,
                    &config.metrics,
                    header.request_id(),
                    status::UNSUPPORTED_OPCODE,
                    "unknown opcode",
                )
                .await?;
            }
        }
    }

    Ok(())
}

fn is_write_operation(opcode: u16) -> bool {
    matches!(
        opcode,
        opcode::DOC_PUT
            | opcode::DOC_DELETE
            | opcode::BUCKET_PUT
            | opcode::BUCKET_DELETE
            | opcode::CATALOG_APPLY
            | opcode::CATALOG_ALTER
            | opcode::CATALOG_DROP
    )
}

fn is_catalog_write_operation(opcode: u16) -> bool {
    matches!(
        opcode,
        opcode::CATALOG_APPLY | opcode::CATALOG_ALTER | opcode::CATALOG_DROP
    )
}

async fn execute<B: StorageBackend>(
    opcode: u16,
    body: Vec<u8>,
    store: Arc<DocumentStore<B>>,
    principal: Principal,
    metrics: Arc<ServerMetrics>,
) -> Result<OperationResponse, OperationError> {
    if opcode == opcode::PING {
        let request = PingRequest::decode(body.as_slice())
            .map_err(|_| OperationError::invalid("malformed PING payload"))?;
        let response = PingResponse {
            payload: request.payload,
        };

        return Ok(OperationResponse {
            opcode: opcode::PONG,
            payload: response.encode_to_vec(),
            diagnostics: OperationDiagnostics::default(),
        });
    }

    tokio::task::spawn_blocking(move || match opcode {
        opcode::DOC_GET => {
            let request = DocumentGetRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed DOC_GET payload"))?;
            operations::document_get(&store, &principal, request)
        }
        opcode::DOC_PUT => {
            let request = DocumentPutRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed DOC_PUT payload"))?;
            operations::document_put(&store, &principal, request)
        }
        opcode::DOC_DELETE => {
            let request = DocumentDeleteRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed DOC_DELETE payload"))?;
            operations::document_delete(&store, &principal, request)
        }
        opcode::QUERY => {
            let request = QueryRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed QUERY payload"))?;
            operations::query(&store, &principal, request)
        }
        opcode::EXPLAIN => {
            let request = ExplainRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed EXPLAIN payload"))?;
            operations::explain(&store, &principal, request)
        }
        opcode::AGGREGATE => {
            let request = AggregateRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed AGGREGATE payload"))?;
            operations::aggregate(&store, &principal, request)
        }
        opcode::BACKUP => {
            let request = BackupRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed BACKUP payload"))?;
            operations::backup(&store, &principal, request)
        }
        opcode::WF_START => {
            let request = WorkflowStartRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed WF_START payload"))?;
            operations::workflow_start(&store, &principal, Arc::clone(&metrics), request)
        }
        opcode::WF_STATUS => {
            let request = WorkflowStatusRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed WF_STATUS payload"))?;
            operations::workflow_status(&store, &principal, request)
        }
        opcode::WF_CANCEL => {
            let request = WorkflowCancelRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed WF_CANCEL payload"))?;
            operations::workflow_cancel(&store, &principal, &metrics, request)
        }
        opcode::WF_RESOLVE => {
            let request = WorkflowResolveRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed WF_RESOLVE payload"))?;
            operations::workflow_resolve(&store, &principal, &metrics, request)
        }
        opcode::WF_LIST => {
            let request = WorkflowListRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed WF_LIST payload"))?;
            operations::workflow_list(&store, &principal, request)
        }
        opcode::BUCKET_GET => {
            let request = BucketGetRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed BUCKET_GET payload"))?;
            operations::bucket_get(&store, &principal, request)
        }
        opcode::BUCKET_PUT => {
            let request = BucketPutRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed BUCKET_PUT payload"))?;
            operations::bucket_put(&store, &principal, request)
        }
        opcode::BUCKET_DELETE => {
            let request = BucketDeleteRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed BUCKET_DELETE payload"))?;
            operations::bucket_delete(&store, &principal, request)
        }
        opcode::BUCKET_SCAN => {
            let request = BucketScanRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed BUCKET_SCAN payload"))?;
            operations::bucket_scan(&store, &principal, request)
        }
        opcode::DESCRIBE_CLUSTER => {
            let request = ClusterRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed DESCRIBE_CLUSTER payload"))?;
            operations::describe_cluster(&store, &principal, request)
        }
        opcode::REPLICATE_FETCH => {
            let request = ReplicationFetchRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed REPLICATE_FETCH payload"))?;
            operations::replication_fetch(&store, &principal, request)
        }
        opcode::REPLICATE_REPORT => {
            let request = ReplicationReportRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed REPLICATE_REPORT payload"))?;
            operations::replication_report(&store, &principal, request)
        }
        opcode::REPLICATE_CURSOR => {
            let request = ReplicationCursorRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed REPLICATE_CURSOR payload"))?;
            operations::replication_cursor(&store, &principal, request)
        }
        opcode::REPLICATE_PUSH => {
            let request = ReplicationPushRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed REPLICATE_PUSH payload"))?;
            operations::replication_push(&store, &principal, request)
        }
        opcode::DESCRIBE_COLLECTION => {
            let request = DescribeCollectionRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed DESCRIBE_COLLECTION payload"))?;
            operations::describe_collection(&store, &principal, request)
        }
        opcode::CATALOG_APPLY => {
            let request = CatalogApplyRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed CATALOG_APPLY payload"))?;
            operations::catalog_apply(&store, &principal, request)
        }
        opcode::CATALOG_DROP => {
            let request = CatalogDropRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed CATALOG_DROP payload"))?;
            operations::catalog_drop(&store, &principal, request)
        }
        opcode::CATALOG_ALTER => {
            let request = CatalogAlterRequest::decode(body.as_slice())
                .map_err(|_| OperationError::invalid("malformed CATALOG_ALTER payload"))?;
            operations::catalog_alter(&store, &principal, request)
        }
        _ => Err(OperationError::internal("unsupported operation")),
    })
    .await
    .map_err(|_| OperationError::internal("worker task failed"))?
}

async fn handle_query_stream<B: StorageBackend, W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    header: &FrameHeader,
    body: &[u8],
    store: Arc<DocumentStore<B>>,
    principal: Principal,
    metrics: Arc<ServerMetrics>,
) -> Result<(), SessionError> {
    let request = match QueryStreamRequest::decode(body) {
        Ok(request) => request,
        Err(_) => {
            send_error(
                writer,
                codec,
                &metrics,
                header.request_id(),
                status::INVALID_REQUEST,
                "malformed QUERY_STREAM payload",
            )
            .await?;
            return Ok(());
        }
    };
    if let Err(error) = operations::check_meta(&store, request.meta.as_ref()) {
        send_error(
            writer,
            codec,
            &metrics,
            header.request_id(),
            error.status(),
            error.message(),
        )
        .await?;
        return Ok(());
    }
    if let Err(error) = store.check_read_freshness() {
        send_error(
            writer,
            codec,
            &metrics,
            header.request_id(),
            status::READ_STALE,
            &error.to_string(),
        )
        .await?;
        return Ok(());
    }
    let total_limit = match operations::query_limit(request.limit, &request.rql) {
        Ok(limit) => limit,
        Err(error) => {
            send_error(
                writer,
                codec,
                &metrics,
                header.request_id(),
                error.status(),
                error.message(),
            )
            .await?;
            return Ok(());
        }
    };
    let chunk_size = if request.chunk_size == 0 {
        DEFAULT_STREAM_CHUNK
    } else {
        request.chunk_size.min(MAX_STREAM_CHUNK)
    } as usize;
    let mut sent = 0_usize;
    let mut cursor = Vec::new();
    let mut stream_id = 0_u32;
    loop {
        let remaining = total_limit.saturating_sub(sent);
        if remaining == 0 {
            write_query_chunk(
                writer,
                codec,
                header.request_id(),
                stream_id,
                QueryChunk {
                    documents: Vec::new(),
                    next_cursor: Vec::new(),
                    r#final: true,
                },
            )
            .await?;
            break;
        }

        let page_limit = remaining.min(chunk_size);
        let store = Arc::clone(&store);
        let principal = principal.clone();
        let partition = request.partition;
        let rql = request.rql.clone();
        let parameters = request.parameters.clone();
        let page_meta = request.meta.clone();
        let page_cursor = cursor.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            operations::query_page(
                &store,
                &principal,
                page_meta.as_ref(),
                partition,
                &rql,
                &parameters,
                page_limit,
                &page_cursor,
            )
        })
        .await;
        let page = match outcome {
            Ok(Ok(page)) => page,
            Ok(Err(error)) => {
                send_error(
                    writer,
                    codec,
                    &metrics,
                    header.request_id(),
                    error.status(),
                    error.message(),
                )
                .await?;
                return Ok(());
            }
            Err(_) => {
                send_error(
                    writer,
                    codec,
                    &metrics,
                    header.request_id(),
                    status::INTERNAL,
                    "query worker task failed",
                )
                .await?;
                return Ok(());
            }
        };

        sent = sent.saturating_add(page.documents.len());
        let final_chunk = page.next_cursor.is_empty() || sent >= total_limit;
        let next_cursor = if final_chunk {
            Vec::new()
        } else {
            page.next_cursor
        };
        write_query_chunk(
            writer,
            codec,
            header.request_id(),
            stream_id,
            QueryChunk {
                documents: page.documents,
                next_cursor: next_cursor.clone(),
                r#final: final_chunk,
            },
        )
        .await?;
        if final_chunk {
            break;
        }
        cursor = next_cursor;
        stream_id = stream_id.wrapping_add(1);
    }

    Ok(())
}

async fn write_query_chunk<W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    request_id: u64,
    stream_id: u32,
    chunk: QueryChunk,
) -> Result<(), SessionError> {
    let header = FrameHeader::new(opcode::QUERY_CHUNK, request_id)
        .as_response(status::OK)
        .with_stream_id(stream_id);
    write_frame(writer, codec, &header, &chunk.encode_to_vec()).await
}

async fn write_operation<W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    request_id: u64,
    response: OperationResponse,
) -> Result<(), SessionError> {
    let header = FrameHeader::new(response.opcode, request_id).as_response(status::OK);
    write_frame(writer, codec, &header, &response.payload).await
}

#[allow(clippy::too_many_arguments)]
async fn handle_batch<B: StorageBackend, W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    header: &FrameHeader,
    body: &[u8],
    limits: BatchLimits,
    store: Arc<DocumentStore<B>>,
    principal: Principal,
    metrics: Arc<ServerMetrics>,
) -> Result<(), SessionError> {
    let subframes = match decode_batch(body, limits) {
        Ok(subframes) => subframes,
        Err(error) => {
            send_error(
                writer,
                codec,
                &metrics,
                header.request_id(),
                status::INVALID_REQUEST,
                &error.to_string(),
            )
            .await?;
            return Ok(());
        }
    };

    for subframe in subframes {
        if matches!(
            subframe.opcode(),
            opcode::CATALOG_APPLY
                | opcode::CATALOG_DROP
                | opcode::CATALOG_ALTER
                | opcode::BACKUP
                | opcode::WF_START
                | opcode::WF_STATUS
                | opcode::WF_CANCEL
                | opcode::QUERY_STREAM
        ) {
            send_error(
                writer,
                codec,
                &metrics,
                subframe.request_id(),
                status::INVALID_REQUEST,
                "operation is not allowed in a batch",
            )
            .await?;
            continue;
        }
        metrics.request(subframe.opcode());
        let started = Instant::now();
        match execute(
            subframe.opcode(),
            subframe.payload().to_vec(),
            Arc::clone(&store),
            principal.clone(),
            Arc::clone(&metrics),
        )
        .await
        {
            Ok(response) => {
                write_operation(writer, codec, subframe.request_id(), response).await?;
            }
            Err(error) => {
                send_error(
                    writer,
                    codec,
                    &metrics,
                    subframe.request_id(),
                    error.status(),
                    error.message(),
                )
                .await?;
            }
        }
        metrics.observe_latency(subframe.opcode(), started.elapsed());
    }

    Ok(())
}

async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_size: usize,
) -> Result<Option<(FrameHeader, Vec<u8>)>, SessionError> {
    let mut header_bytes = [0_u8; HEADER_LEN];
    if let Err(error) = reader.read_exact(&mut header_bytes).await {
        return match error.kind() {
            std::io::ErrorKind::UnexpectedEof => Ok(None),
            _ => Err(SessionError::Io(error)),
        };
    }
    let header = FrameHeader::decode(&header_bytes)?;
    let payload_len = usize::try_from(header.payload_len()).unwrap_or(usize::MAX);
    if payload_len > max_frame_size {
        return Err(ProtocolError::PayloadTooLarge {
            length: payload_len,
            limit: max_frame_size,
        }
        .into());
    }
    let mut payload = vec![0_u8; payload_len];
    if let Err(error) = reader.read_exact(&mut payload).await {
        return match error.kind() {
            std::io::ErrorKind::UnexpectedEof => Err(SessionError::Closed),
            _ => Err(SessionError::Io(error)),
        };
    }

    Ok(Some((header, payload)))
}

async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    header: &FrameHeader,
    payload: &[u8],
) -> Result<(), SessionError> {
    let frame = codec.encode(header, payload)?;
    writer.write_all(&frame).await?;
    writer.flush().await?;

    Ok(())
}

async fn send_error<W: AsyncWrite + Unpin>(
    writer: &mut W,
    codec: &FrameCodec,
    metrics: &ServerMetrics,
    request_id: u64,
    code: u16,
    message: &str,
) -> Result<(), SessionError> {
    metrics.error();
    let payload = ErrorResponse {
        message: message.to_owned(),
        retryable: false,
        retry_after_millis: 0,
        catalog_generation: 0,
        details: Default::default(),
    };
    let header = FrameHeader::new(opcode::ERROR, request_id).as_response(code);
    write_frame(writer, codec, &header, &payload.encode_to_vec()).await
}

fn version_supported(hello: &HelloRequest) -> bool {
    let server = (u32::from(VERSION_MAJOR), u32::from(VERSION_MINOR));
    let min = (hello.protocol_min_major, hello.protocol_min_minor);
    let max = (hello.protocol_max_major, hello.protocol_max_minor);

    (hello.protocol_max_major == 0 && hello.protocol_max_minor == 0)
        || (min <= server && server <= max)
}

fn authenticate(
    hello: &HelloRequest,
    config: &ServerConfig,
    peer: SocketAddr,
    security: SecurityMode,
) -> Result<Principal, (u16, String)> {
    if security == SecurityMode::None && !peer.ip().is_loopback() && !config.allow_plaintext_remote
    {
        return Err((
            status::AUTH_FAILED,
            "plaintext remote sessions are disabled".to_owned(),
        ));
    }

    if let Some(authenticator) = &config.auth {
        if hello.auth_method != AuthMethod::Bearer as i32 {
            return Err((status::AUTH_FAILED, "authentication failed".to_owned()));
        }
        let token = std::str::from_utf8(&hello.auth_token)
            .map_err(|_| (status::AUTH_FAILED, "authentication failed".to_owned()))?;
        let principal = authenticator
            .authenticate(token, unix_seconds())
            .map_err(|error| {
                tracing::debug!(%error, "token authentication failed");
                (status::AUTH_FAILED, "authentication failed".to_owned())
            })?;

        return Ok(principal);
    }

    match &config.auth_token {
        Some(expected) => {
            if hello.auth_method != AuthMethod::Bearer as i32
                || !constant_time_eq(&hello.auth_token, expected)
            {
                return Err((status::AUTH_FAILED, "authentication failed".to_owned()));
            }

            Ok(Principal::admin("admin"))
        }
        None => {
            if hello.auth_method != AuthMethod::None as i32 {
                return Err((
                    status::AUTH_FAILED,
                    "server does not accept bearer tokens".to_owned(),
                ));
            }

            Ok(Principal::anonymous())
        }
    }
}

fn select_compression(hello: &HelloRequest) -> CompressionAlgorithm {
    if hello.compression_algorithms & compression_bit::ZSTD != 0 {
        CompressionAlgorithm::Zstd
    } else if hello.compression_algorithms & compression_bit::LZ4 != 0 {
        CompressionAlgorithm::Lz4
    } else {
        CompressionAlgorithm::None
    }
}

fn select_threshold(hello: &HelloRequest, config: &ServerConfig) -> usize {
    let requested = if hello.compression_threshold == 0 {
        config.compression_threshold
    } else {
        hello.compression_threshold as usize
    };

    requested.clamp(256, 8192)
}

fn negotiated_max_frame(hello: &HelloRequest, config: &ServerConfig) -> usize {
    let requested = if hello.max_frame_size == 0 {
        config.max_frame_size
    } else {
        hello.max_frame_size as usize
    };

    requested.min(config.max_frame_size).max(HEADER_LEN)
}

fn negotiated_limit(requested: u32, limit: usize) -> usize {
    if requested == 0 {
        limit
    } else {
        (requested as usize).min(limit).max(1)
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }

    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

fn session_id() -> Vec<u8> {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let mut state = operations::now_micros()
        ^ (u64::from(std::process::id()) << 32)
        ^ COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut output = vec![0_u8; 16];
    for chunk in output.chunks_mut(8) {
        state = splitmix64(state);
        chunk.copy_from_slice(&state.to_le_bytes());
    }

    output
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut result = value;
    result = (result ^ (result >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    result = (result ^ (result >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    result ^ (result >> 31)
}

#[derive(Debug)]
pub(crate) enum SessionError {
    Closed,
    Io(std::io::Error),
    Protocol(ProtocolError),
}

impl fmt::Display for SessionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("session closed"),
            Self::Io(error) => write!(formatter, "session I/O error: {error}"),
            Self::Protocol(error) => write!(formatter, "session protocol error: {error}"),
        }
    }
}

impl std::error::Error for SessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Closed => None,
        }
    }
}

impl From<std::io::Error> for SessionError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<ProtocolError> for SessionError {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol(error)
    }
}
