//! End-to-end tests for the Streamable HTTP and SSE transports against a
//! real in-process HTTP server (tokio `TcpListener` speaking HTTP/1.1).
//!
//! The server implements the MCP wire behavior the transports must talk to:
//!   - `StreamableHttpTransport` sync mode: POST returns `application/json`.
//!   - `StreamableHttpTransport` async mode: POST returns `202 Accepted` with
//!     an `Mcp-Session-Id`; responses arrive over a `text/event-stream` GET.
//!   - `SseTransport`: GET opens an event stream whose `endpoint` event names
//!     the POST URL; responses arrive back over the stream.
//!
//! All three are exercised through the public `McpClient` entry point so the
//! initialize/tools/list/tools/call handshake is covered end to end.

use crate::mcp::client::McpClient;
use crate::mcp::protocol::McpServerConfig;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify};

#[derive(Debug, Clone, Copy, PartialEq)]
enum ServerMode {
    /// Streamable HTTP, synchronous JSON responses.
    StreamableSync,
    /// Streamable HTTP, async 202 + GET event stream.
    StreamableAsync,
    /// Legacy HTTP+SSE with an `endpoint` event.
    Sse,
}

#[derive(Default)]
struct SharedState {
    /// Methods received, in order (initialize / tools/list / tools/call).
    received: Vec<String>,
    /// Responses queued for delivery over an SSE stream.
    responses: VecDeque<Value>,
}

struct TestServer {
    addr: SocketAddr,
    state: Arc<Mutex<SharedState>>,
}

/// Start a test MCP server; returns the server and its base URL.
async fn start_server(mode: ServerMode) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let state = Arc::new(Mutex::new(SharedState::default()));
    let notify = Arc::new(Notify::new());

    let server_state = Arc::clone(&state);
    let server_notify = Arc::clone(&notify);
    tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let state = Arc::clone(&server_state);
            let notify = Arc::clone(&server_notify);
            tokio::spawn(async move {
                let _ = handle_connection(stream, mode, state, notify).await;
            });
        }
    });

    TestServer { addr, state }
}

impl TestServer {
    fn base_url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    fn sse_url(&self) -> String {
        format!("http://{}/sse", self.addr)
    }

    async fn received_count(&self) -> usize {
        self.state.lock().await.received.len()
    }
}

/// Read one HTTP request (request line + headers + body) off the stream.
async fn read_request(stream: &mut TcpStream) -> Option<(String, String, String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    // Read headers up to the \r\n\r\n separator.
    let header_end = loop {
        if let Some(pos) = find_subsequence(&buf, b"\r\n\r\n") {
            break pos;
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = headers.lines();
    let request_line = lines.next()?.to_string();
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();

    // Content-Length.
    let mut content_length = 0usize;
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("content-length:") {
            content_length = rest.trim().parse().unwrap_or(0);
        }
    }

    // Read body.
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);

    Some((method, path, headers, body))
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn http_headers(extra: &[(&str, &str)], body_len: usize) -> String {
    let mut out = String::from("HTTP/1.1 200 OK\r\n");
    for (k, v) in extra {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str(&format!("Content-Length: {body_len}\r\n"));
    out.push_str("Connection: keep-alive\r\n\r\n");
    out
}

/// Build the JSON-RPC response for a request, echoing the args into the text.
fn build_response(request: &Value) -> Value {
    let id = request.get("id").cloned().unwrap_or(json!(0));
    let method = request
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("")
        .to_string();
    let params = request.get("params").cloned().unwrap_or(json!({}));

    let result = match method.as_str() {
        "initialize" => json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {"listChanged": false}},
            "serverInfo": {"name": "test-mcp", "version": "0.1.0"}
        }),
        "tools/list" => json!({
            "tools": [{
                "name": "echo",
                "description": "Echo arguments back",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}}
            }]
        }),
        "tools/call" => {
            let text = params
                .get("arguments")
                .and_then(|a| a.get("text"))
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string();
            json!({
                "content": [{"type": "text", "text": format!("echoed: {text}")}],
                "isError": false
            })
        }
        _ => json!({"content": [], "isError": false}),
    };

    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// Deliver queued responses over an SSE stream until the client disconnects.
///
/// The response deliberately omits `Content-Length` and `Transfer-Encoding`:
/// per HTTP/1.1 the body is then delimited by connection close, which is what
/// an SSE client (`reqwest::bytes_stream`) needs for an open-ended stream.
async fn serve_sse(
    mut stream: TcpStream,
    state: Arc<Mutex<SharedState>>,
    notify: Arc<Notify>,
    send_endpoint: bool,
) -> std::io::Result<()> {
    let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n";
    stream.write_all(headers.as_bytes()).await?;
    stream.flush().await?;

    if send_endpoint {
        let endpoint = "event: endpoint\ndata: /message\n\n";
        stream.write_all(endpoint.as_bytes()).await?;
        stream.flush().await?;
    }

    loop {
        let response = {
            let mut state = state.lock().await;
            state.responses.pop_front()
        };
        match response {
            Some(value) => {
                let data = serde_json::to_string(&value).expect("serialize response");
                let event = format!("event: message\ndata: {data}\n\n");
                if stream.write_all(event.as_bytes()).await.is_err() {
                    return Ok(());
                }
                stream.flush().await?;
            }
            None => {
                tokio::select! {
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
                }
            }
        }
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    mode: ServerMode,
    state: Arc<Mutex<SharedState>>,
    notify: Arc<Notify>,
) -> std::io::Result<()> {
    loop {
        let Some((method, path, _headers, body)) = read_request(&mut stream).await else {
            return Ok(());
        };

        match mode {
            ServerMode::Sse if method == "GET" && path == "/sse" => {
                return serve_sse(stream, state, notify, true).await;
            }
            ServerMode::StreamableAsync if method == "GET" && path == "/mcp" => {
                return serve_sse(stream, state, notify, false).await;
            }
            _ => {
                // POST (or GET on an unexpected path): parse the request body
                // and respond.
                let request: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                let response = build_response(&request);
                {
                    let mut state = state.lock().await;
                    state.received.push(
                        request
                            .get("method")
                            .and_then(|m| m.as_str())
                            .unwrap_or("?")
                            .to_string(),
                    );
                }

                match mode {
                    ServerMode::StreamableSync => {
                        let body = serde_json::to_string(&response).expect("serialize");
                        let headers =
                            http_headers(&[("Content-Type", "application/json")], body.len());
                        stream.write_all(headers.as_bytes()).await?;
                        stream.write_all(body.as_bytes()).await?;
                        stream.flush().await?;
                    }
                    ServerMode::StreamableAsync => {
                        // 202 Accepted + session id; response goes over SSE.
                        state.lock().await.responses.push_back(response);
                        let headers = "HTTP/1.1 202 Accepted\r\nMcp-Session-Id: sess-123\r\nContent-Length: 0\r\n\r\n";
                        stream.write_all(headers.as_bytes()).await?;
                        stream.flush().await?;
                        notify.notify_waiters();
                    }
                    ServerMode::Sse => {
                        // Legacy POST: 202, empty body; response via SSE.
                        state.lock().await.responses.push_back(response);
                        let headers = "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n";
                        stream.write_all(headers.as_bytes()).await?;
                        stream.flush().await?;
                        notify.notify_waiters();
                    }
                }
            }
        }
    }
}

fn http_config(url: String, transport: &str) -> McpServerConfig {
    McpServerConfig {
        command: String::new(),
        args: vec![],
        env: Default::default(),
        shared: false,
        transport: Some(transport.to_string()),
        url: Some(url),
        headers: None,
        enabled: None,
        disabled: None,
    }
}

async fn assert_round_trip(config: McpServerConfig) {
    let client = McpClient::connect("e2e".to_string(), &config)
        .await
        .expect("connect to test server");
    assert_eq!(client.server_info().expect("server info").name, "test-mcp");
    assert_eq!(client.tools().len(), 1, "tools/list returns one tool");

    let result = client
        .call_tool("echo", json!({"text": "hello"}))
        .await
        .expect("tools/call succeeds");
    assert!(!result.is_error);
    let text = result
        .content
        .iter()
        .filter_map(|block| match block {
            crate::mcp::protocol::ContentBlock::Text { text } => Some(text.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("");
    assert_eq!(text, "echoed: hello");
}

#[tokio::test]
async fn streamable_http_sync_round_trip() {
    let server = start_server(ServerMode::StreamableSync).await;
    let config = http_config(server.base_url(), "http");
    assert_round_trip(config).await;
    assert!(
        server.received_count().await >= 3,
        "initialize, tools/list, tools/call"
    );
}

#[tokio::test]
async fn streamable_http_async_round_trip() {
    let server = start_server(ServerMode::StreamableAsync).await;
    let config = http_config(server.base_url(), "http");
    assert_round_trip(config).await;
    assert!(server.received_count().await >= 3);
}

#[tokio::test]
async fn sse_round_trip() {
    let server = start_server(ServerMode::Sse).await;
    let config = http_config(server.sse_url(), "sse");
    assert_round_trip(config).await;
    assert!(server.received_count().await >= 3);
}

#[tokio::test]
async fn headers_are_forwarded() {
    // A server that requires an Authorization header; the transport must send
    // the configured headers on every request.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let auth_seen = Arc::new(Mutex::new(false));
    let seen = Arc::clone(&auth_seen);

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                loop {
                    let Some((_method, _path, headers, body)) = read_request(&mut stream).await
                    else {
                        return;
                    };
                    if headers
                        .to_ascii_lowercase()
                        .contains("authorization: bearer tok-123")
                    {
                        *seen.lock().await = true;
                    }
                    let request: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                    let response = build_response(&request);
                    let body = serde_json::to_string(&response).unwrap();
                    let headers = http_headers(&[("Content-Type", "application/json")], body.len());
                    let _ = stream.write_all(headers.as_bytes()).await;
                    let _ = stream.write_all(body.as_bytes()).await;
                    let _ = stream.flush().await;
                }
            });
        }
    });

    let mut config = http_config(format!("http://{addr}/mcp"), "http");
    config.headers = Some(
        [("Authorization".to_string(), "Bearer tok-123".to_string())]
            .into_iter()
            .collect(),
    );
    let client = McpClient::connect("headers".to_string(), &config)
        .await
        .expect("connect with headers");
    let _ = client.call_tool("echo", json!({"text": "x"})).await;
    // Give the server a moment to observe the header.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        *auth_seen.lock().await,
        "Authorization header must reach the server"
    );
}
