//! MCP transport implementations.
//!
//! Each transport wires a JSON-RPC writer channel (request text produced by
//! [`McpHandle`](super::client::McpHandle)) and a reader that parses responses
//! and resolves them against the shared [`ResponseRouter`]. Three transports
//! exist:
//!
//! - [`StdioTransport`]: a local subprocess speaking newline-delimited
//!   JSON-RPC over stdin/stdout.
//! - [`StreamableHttpTransport`]: MCP Streamable HTTP. Requests are POSTed;
//!   responses arrive either synchronously as `application/json` or, for
//!   asynchronous servers, over a `text/event-stream` GET connection.
//! - [`SseTransport`]: the legacy HTTP+SSE transport, where a GET opens an
//!   event stream whose `endpoint` event names the POST endpoint.

use super::protocol::*;
use anyhow::{Context, Result};
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

/// Correlates JSON-RPC responses to pending requests by id.
///
/// A request registers a oneshot sender under its id; whichever transport
/// observes the response (stdio line, POST body, SSE event) dispatches it.
#[derive(Clone, Default)]
pub(crate) struct ResponseRouter {
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<JsonRpcResponse>>>>,
}

impl ResponseRouter {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) async fn register(&self, id: u64, tx: oneshot::Sender<JsonRpcResponse>) {
        self.pending.lock().await.insert(id, tx);
    }

    pub(crate) async fn dispatch(&self, response: JsonRpcResponse) {
        let Some(id) = response.id else {
            return; // Notification (no id): nothing pending.
        };
        let tx = self.pending.lock().await.remove(&id);
        if let Some(tx) = tx {
            let _ = tx.send(response);
        }
    }

    pub(crate) async fn fail(&self, id: u64, message: impl Into<String>) {
        let tx = self.pending.lock().await.remove(&id);
        if let Some(tx) = tx {
            let _ = tx.send(error_response(id, message.into()));
        }
    }

    /// Fail every pending request (transport is dead).
    pub(crate) async fn fail_all(&self, message: impl Into<String>) {
        let message = message.into();
        let pending = std::mem::take(&mut *self.pending.lock().await);
        for (id, tx) in pending {
            let _ = tx.send(error_response(id, message.clone()));
        }
    }
}

fn error_response(id: u64, message: String) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".to_string(),
        id: Some(id),
        result: None,
        error: Some(JsonRpcError {
            code: -32000,
            message,
            data: None,
        }),
    }
}

// ---------------------------------------------------------------------------
// Server-Sent Events parsing
// ---------------------------------------------------------------------------

/// One parsed SSE event.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SseEvent {
    pub(crate) event: Option<String>,
    pub(crate) data: String,
}

/// Incremental SSE parser. Feed arbitrary chunks; complete events come out,
/// incomplete trailing data is buffered. Accepts LF, CRLF, and CR endings
/// (normalized to LF before splitting on blank lines).
#[derive(Debug, Default)]
pub(crate) struct SseParser {
    buf: Vec<u8>,
}

impl SseParser {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        // Normalize CRLF and bare CR to LF so a single `\n\n` split works.
        let mut i = 0;
        while i < chunk.len() {
            match chunk[i] {
                b'\r' => {
                    self.buf.push(b'\n');
                    if chunk.get(i + 1) == Some(&b'\n') {
                        i += 1;
                    }
                }
                b => self.buf.push(b),
            }
            i += 1;
        }

        let mut events = Vec::new();
        while let Some(pos) = self.buf.windows(2).position(|w| w == b"\n\n") {
            let end = pos + 2;
            let block = self.buf.drain(..end).collect::<Vec<_>>();
            events.push(parse_block(&String::from_utf8_lossy(&block)));
        }
        events
    }
}

/// Parse one event block (may contain multiple LF-terminated lines). `data:`
/// lines are joined with `\n` per the SSE spec; `event:` sets the event name.
fn parse_block(block: &str) -> SseEvent {
    let mut event = None;
    let mut data = String::new();
    for line in block.lines() {
        if let Some(value) = line.strip_prefix("event:") {
            event = Some(value.trim().to_string());
        } else if let Some(value) = line.strip_prefix("data:") {
            let value = value.strip_prefix(' ').unwrap_or(value);
            if !data.is_empty() {
                data.push('\n');
            }
            data.push_str(value);
        }
        // id:, retry:, and comment lines (`: ...`) are intentionally ignored.
    }
    SseEvent { event, data }
}

// ---------------------------------------------------------------------------
// Stdio transport
// ---------------------------------------------------------------------------

/// Local MCP subprocess over stdin/stdout.
pub(crate) struct StdioTransport {
    child: Child,
}

impl StdioTransport {
    /// Spawn the configured subprocess and start reader/writer tasks wired to
    /// `router` and `writer_rx`.
    pub(crate) fn spawn(
        name: &str,
        config: &McpServerConfig,
        working_dir: Option<&std::path::Path>,
        router: ResponseRouter,
        mut writer_rx: mpsc::Receiver<String>,
    ) -> Result<Self> {
        let mut env: HashMap<String, String> = std::env::vars().collect();
        env.extend(config.env.clone());

        let mut command = Command::new(&config.command);
        command
            .args(&config.args)
            .envs(&env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(dir) = working_dir.filter(|dir| dir.is_dir()) {
            command.current_dir(dir);
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("Failed to spawn MCP server: {}", config.command))?;

        let stdin = child.stdin.take().context("No stdin")?;
        let stdout = child.stdout.take().context("No stdout")?;
        let stderr = child.stderr.take().context("No stderr")?;

        // Forward stderr to the log (MCP servers log there).
        let server_name = name.to_string();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            crate::logging::warn(&format!(
                                "MCP [{}] stderr: {}",
                                server_name, trimmed
                            ));
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        // Writer: drain the request channel into the subprocess stdin.
        let mut stdin = stdin;
        tokio::spawn(async move {
            while let Some(msg) = writer_rx.recv().await {
                if stdin.write_all(msg.as_bytes()).await.is_err() {
                    break;
                }
                if stdin.flush().await.is_err() {
                    break;
                }
            }
        });

        // Reader: newline-delimited JSON-RPC responses -> router.
        let reader_router = router.clone();
        let reader_name = name.to_string();
        let mut reader = BufReader::new(stdout);
        tokio::spawn(async move {
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => {
                        crate::logging::debug(&format!("MCP [{}]: stdout EOF", reader_name));
                        break;
                    }
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(response) = serde_json::from_str::<JsonRpcResponse>(trimmed) {
                            reader_router.dispatch(response).await;
                        } else {
                            crate::logging::debug(&format!(
                                "MCP [{}] non-JSON output: {}",
                                reader_name, trimmed
                            ));
                        }
                    }
                    Err(e) => {
                        crate::logging::warn(&format!("MCP [{}] read error: {}", reader_name, e));
                        break;
                    }
                }
            }
            // The process went away: fail anything still pending so callers
            // don't hang until the request timeout.
            reader_router
                .fail_all(format!("MCP server '{reader_name}' closed its stdout"))
                .await;
        });

        Ok(Self { child })
    }

    pub(crate) fn is_running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub(crate) async fn shutdown(&mut self) {
        let _ = self.child.kill().await;
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        // A dropped `Child` does not kill the process; make sure an abandoned
        // client cannot leave a zombie MCP server behind.
        let _ = self.child.start_kill();
    }
}

// ---------------------------------------------------------------------------
// Streamable HTTP transport
// ---------------------------------------------------------------------------

/// MCP Streamable HTTP transport (2025-03-26 / 2025-06-18).
///
/// Requests are POSTed as `application/json`. A synchronous server answers
/// with `application/json`; an asynchronous server answers `202 Accepted` and
/// delivers the response over a `text/event-stream` GET connection, which we
/// open on demand and keep alive until the server closes it. The
/// `Mcp-Session-Id` response header is captured and echoed on later requests.
pub(crate) struct StreamableHttpTransport {
    client: reqwest::Client,
    url: String,
    headers: HashMap<String, String>,
    router: ResponseRouter,
    session_id: Arc<Mutex<Option<String>>>,
    get_stream_active: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
}

impl StreamableHttpTransport {
    pub(crate) async fn spawn(
        name: &str,
        url: &str,
        headers: &Option<HashMap<String, String>>,
        router: ResponseRouter,
        mut writer_rx: mpsc::Receiver<String>,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .build()
            .context("Failed to build HTTP client")?;

        let session_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let get_stream_active = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(true));

        let transport = Self {
            client,
            url: url.to_string(),
            headers: headers.clone().unwrap_or_default(),
            router: router.clone(),
            session_id: Arc::clone(&session_id),
            get_stream_active: Arc::clone(&get_stream_active),
            alive: Arc::clone(&alive),
        };

        // Writer: POST each JSON-RPC message and dispatch whatever comes back.
        let writer_name = name.to_string();
        let writer_transport = transport.clone();
        tokio::spawn(async move {
            while let Some(msg) = writer_rx.recv().await {
                if !alive.load(Ordering::SeqCst) {
                    break;
                }
                if let Err(e) = writer_transport.post(&msg).await {
                    let id = json_rpc_id(&msg);
                    if let Some(id) = id {
                        router
                            .fail(id, format!("HTTP transport error: {e:#}"))
                            .await;
                    }
                    crate::logging::warn(&format!(
                        "MCP [{}] HTTP POST failed: {:#}",
                        writer_name, e
                    ));
                }
            }
        });

        Ok(transport)
    }

    async fn post(&self, msg: &str) -> Result<()> {
        let mut req = self
            .client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream")
            .body(msg.trim().to_string());
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        if let Some(sid) = self.session_id.lock().await.as_deref() {
            req = req.header("Mcp-Session-Id", sid);
        }

        let resp = req.send().await?;
        self.capture_session(&resp).await;
        let status = resp.status();

        if status == reqwest::StatusCode::ACCEPTED {
            // Asynchronous server: response arrives over the GET stream.
            self.ensure_get_stream().await;
            return Ok(());
        }
        if status == reqwest::StatusCode::NO_CONTENT {
            return Ok(());
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("HTTP {}: {}", status, body);
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if content_type.starts_with("text/event-stream") {
            // The server streams responses over this POST connection (some
            // implementations, including the reference SDK, do this for the
            // session-establishing request). Consume the stream in a detached
            // task so the writer stays available for subsequent requests; the
            // SSE events carry the actual JSON-RPC responses.
            let router = self.router.clone();
            tokio::spawn(async move {
                let _ = Self::consume_stream_with_router(resp, router).await;
            });
            Ok(())
        } else {
            // application/json (or absent content type): parse the body.
            let bytes = resp.bytes().await?;
            if let Ok(response) = serde_json::from_slice::<JsonRpcResponse>(&bytes) {
                self.router.dispatch(response).await;
            } else {
                crate::logging::debug(&format!(
                    "MCP [{}] non-JSON POST response body: {}",
                    self.url,
                    String::from_utf8_lossy(&bytes)
                ));
            }
            Ok(())
        }
    }

    async fn capture_session(&self, resp: &reqwest::Response) {
        if let Some(sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
        {
            *self.session_id.lock().await = Some(sid.to_string());
        }
    }

    /// Open a GET `text/event-stream` connection if one is not already active,
    /// and forward `message` events to the router until the server closes it.
    async fn ensure_get_stream(&self) {
        if self.get_stream_active.swap(true, Ordering::SeqCst) {
            return;
        }

        let client = self.client.clone();
        let url = self.url.clone();
        let headers = self.headers.clone();
        let session_id = Arc::clone(&self.session_id);
        let router = self.router.clone();
        let alive = Arc::clone(&self.alive);
        let get_stream_active = Arc::clone(&self.get_stream_active);
        let name = url.clone();

        tokio::spawn(async move {
            let mut req = client.get(&url).header("Accept", "text/event-stream");
            for (k, v) in &headers {
                req = req.header(k, v);
            }
            if let Some(sid) = session_id.lock().await.as_deref() {
                req = req.header("Mcp-Session-Id", sid);
            }

            let result = req.send().await;
            match result {
                Ok(resp) if resp.status().is_success() => {
                    // Keep reading until the server closes the stream or the
                    // transport shuts down.
                    let mut stream = resp.bytes_stream();
                    let mut parser = SseParser::new();
                    loop {
                        tokio::select! {
                            chunk = stream.next() => {
                                match chunk {
                                    Some(Ok(chunk)) => {
                                        for event in parser.feed(&chunk) {
                                            dispatch_sse_message(&router, &event).await;
                                        }
                                    }
                                    Some(Err(e)) => {
                                        crate::logging::debug(&format!(
                                            "MCP [{}] GET stream read error: {e}",
                                            name
                                        ));
                                        break;
                                    }
                                    None => break,
                                }
                            }
                            _ = shutdown_wait(&alive) => break,
                        }
                    }
                }
                Ok(resp) => {
                    crate::logging::debug(&format!(
                        "MCP [{}] GET stream returned HTTP {}",
                        name,
                        resp.status()
                    ));
                }
                Err(e) => {
                    crate::logging::debug(&format!("MCP [{}] GET stream error: {e}", name));
                }
            }
            get_stream_active.store(false, Ordering::SeqCst);
        });
    }

    /// Consume a `text/event-stream` response body, dispatching `message`
    /// events to the router until the server closes the stream.
    async fn consume_stream_with_router(
        resp: reqwest::Response,
        router: ResponseRouter,
    ) -> Result<()> {
        let mut stream = resp.bytes_stream();
        let mut parser = SseParser::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            for event in parser.feed(&chunk) {
                dispatch_sse_message(&router, &event).await;
            }
        }
        Ok(())
    }
}

impl Clone for StreamableHttpTransport {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            url: self.url.clone(),
            headers: self.headers.clone(),
            router: self.router.clone(),
            session_id: Arc::clone(&self.session_id),
            get_stream_active: Arc::clone(&self.get_stream_active),
            alive: Arc::clone(&self.alive),
        }
    }
}

impl StreamableHttpTransport {
    pub(crate) fn is_running(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub(crate) async fn shutdown(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// Legacy SSE transport
// ---------------------------------------------------------------------------

/// Legacy HTTP+SSE transport.
///
/// A GET request opens a `text/event-stream`. The server's `endpoint` event
/// names the POST endpoint for JSON-RPC requests; responses are delivered back
/// over the same event stream. Session ids travel as part of the endpoint URL.
pub(crate) struct SseTransport {
    client: reqwest::Client,
    url: String,
    headers: HashMap<String, String>,
    router: ResponseRouter,
    /// POST endpoint discovered from the `endpoint` event. A watch channel so
    /// the writer can wait for it without a lost-wakeup race.
    endpoint: watch::Sender<Option<String>>,
    endpoint_rx: watch::Receiver<Option<String>>,
    alive: Arc<AtomicBool>,
}

impl SseTransport {
    pub(crate) async fn spawn(
        name: &str,
        url: &str,
        headers: &Option<HashMap<String, String>>,
        router: ResponseRouter,
        mut writer_rx: mpsc::Receiver<String>,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .build()
            .context("Failed to build HTTP client")?;

        let (endpoint_tx, endpoint_rx) = watch::channel(None);
        let alive = Arc::new(AtomicBool::new(true));

        let transport = Self {
            client,
            url: url.to_string(),
            headers: headers.clone().unwrap_or_default(),
            router: router.clone(),
            endpoint: endpoint_tx,
            endpoint_rx,
            alive: Arc::clone(&alive),
        };

        // Reader: the GET event stream. Discovers the POST endpoint and
        // dispatches responses.
        let reader_transport = transport.clone();
        let reader_name = name.to_string();
        tokio::spawn(async move {
            if let Err(e) = reader_transport.read_stream().await {
                crate::logging::warn(&format!("MCP [{}] SSE stream ended: {e:#}", reader_name));
            }
            reader_transport
                .router
                .fail_all(format!("MCP server '{reader_name}' closed its SSE stream"))
                .await;
            reader_transport.alive.store(false, Ordering::SeqCst);
        });

        // Writer: POST each JSON-RPC message to the discovered endpoint.
        let writer_transport = transport.clone();
        let writer_name = name.to_string();
        tokio::spawn(async move {
            while let Some(msg) = writer_rx.recv().await {
                if !alive.load(Ordering::SeqCst) {
                    break;
                }
                // Wait for the endpoint event before the first POST.
                if writer_transport.endpoint_rx.borrow().is_none() {
                    let mut endpoint_rx = writer_transport.endpoint_rx.clone();
                    tokio::select! {
                        result = endpoint_rx.wait_for(|ep| ep.is_some()) => {
                            if result.is_err() {
                                break; // sender dropped (transport gone)
                            }
                        }
                        _ = shutdown_wait(&writer_transport.alive) => break,
                    }
                }
                if !alive.load(Ordering::SeqCst) {
                    break;
                }
                if let Err(e) = writer_transport.post(&msg).await {
                    let id = json_rpc_id(&msg);
                    if let Some(id) = id {
                        router.fail(id, format!("SSE transport error: {e:#}")).await;
                    }
                    crate::logging::warn(&format!(
                        "MCP [{}] SSE POST failed: {:#}",
                        writer_name, e
                    ));
                }
            }
        });

        Ok(transport)
    }

    /// Read the event stream until the server closes it. The `endpoint` event
    /// unblocks the writer; `message` events are dispatched to the router.
    async fn read_stream(&self) -> Result<()> {
        let mut req = self
            .client
            .get(&self.url)
            .header("Accept", "text/event-stream");
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("GET {} returned HTTP {}", self.url, resp.status());
        }

        let mut stream = resp.bytes_stream();
        let mut parser = SseParser::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            for event in parser.feed(&chunk) {
                match event.event.as_deref() {
                    Some("endpoint") => {
                        let resolved = resolve_url(&self.url, event.data.trim());
                        let _ = self.endpoint.send(Some(resolved));
                    }
                    _ => dispatch_sse_message(&self.router, &event).await,
                }
            }
        }
        Ok(())
    }

    /// POST one JSON-RPC message to the discovered endpoint. Legacy servers
    /// respond with 202 and an empty body; responses arrive over the event
    /// stream, so a JSON body is dispatched defensively.
    async fn post(&self, msg: &str) -> Result<()> {
        let endpoint = self
            .endpoint_rx
            .borrow()
            .clone()
            .context("SSE endpoint not discovered")?;

        let mut req = self
            .client
            .post(&endpoint)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream")
            .body(msg.trim().to_string());
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }

        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("HTTP {}: {}", status, body)
        }
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if content_type.starts_with("application/json") {
            let bytes = resp.bytes().await?;
            if let Ok(response) = serde_json::from_slice::<JsonRpcResponse>(&bytes) {
                self.router.dispatch(response).await;
            }
        }
        Ok(())
    }
}

impl Clone for SseTransport {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            url: self.url.clone(),
            headers: self.headers.clone(),
            router: self.router.clone(),
            endpoint: self.endpoint.clone(),
            endpoint_rx: self.endpoint_rx.clone(),
            alive: Arc::clone(&self.alive),
        }
    }
}

impl SseTransport {
    pub(crate) fn is_running(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub(crate) async fn shutdown(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// Resolve a possibly-relative endpoint URL against the base stream URL.
fn resolve_url(base: &str, endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        return endpoint.to_string();
    }
    match url::Url::parse(base) {
        Ok(parsed) => parsed
            .join(endpoint)
            .map(|u| u.to_string())
            .unwrap_or_else(|_| endpoint.to_string()),
        Err(_) => endpoint.to_string(),
    }
}

/// Extract the JSON-RPC request id from a serialized request, if any.
fn json_rpc_id(msg: &str) -> Option<u64> {
    let value: Value = serde_json::from_str(msg).ok()?;
    value.get("id")?.as_u64()
}

/// Dispatch an SSE event's data to the router. Both `event: message` events
/// and bare `data:` events (some servers omit the event name) are treated as
/// JSON-RPC responses; `ping`/`error` etc. are ignored.
async fn dispatch_sse_message(router: &ResponseRouter, event: &SseEvent) {
    let is_message = match event.event.as_deref() {
        None => true,
        Some(name) => name == "message",
    };
    if is_message && !event.data.trim().is_empty() {
        if let Ok(response) = serde_json::from_str::<JsonRpcResponse>(event.data.trim()) {
            router.dispatch(response).await;
        } else {
            crate::logging::debug(&format!("MCP: non-JSON SSE message data: {}", event.data));
        }
    }
}

/// Resolves when `alive` flips to false. Used to break out of otherwise
/// indefinite stream reads on shutdown.
async fn shutdown_wait(alive: &AtomicBool) {
    while alive.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

// ---------------------------------------------------------------------------
// Connection wrapper
// ---------------------------------------------------------------------------

/// One live MCP connection, regardless of transport.
pub(crate) enum McpConnection {
    Stdio(StdioTransport),
    StreamableHttp(StreamableHttpTransport),
    Sse(SseTransport),
}

impl McpConnection {
    pub(crate) fn is_running(&mut self) -> bool {
        match self {
            McpConnection::Stdio(t) => t.is_running(),
            McpConnection::StreamableHttp(t) => t.is_running(),
            McpConnection::Sse(t) => t.is_running(),
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        match self {
            McpConnection::Stdio(t) => t.shutdown().await,
            McpConnection::StreamableHttp(t) => t.shutdown().await,
            McpConnection::Sse(t) => t.shutdown().await,
        }
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod transport_tests;

#[cfg(all(test, unix))]
#[path = "transport_e2e_tests.rs"]
mod transport_e2e_tests;
