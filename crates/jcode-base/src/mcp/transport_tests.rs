//! Tests for the MCP transport layer (SSE parsing, response router, URL
//! resolution). The full HTTP round-trips are covered by the integration
//! tests in `transport_e2e_tests.rs`.

use super::*;

// ---------------------------------------------------------------------------
// SseParser
// ---------------------------------------------------------------------------

#[test]
fn sse_parser_single_event_lf() {
    let mut parser = SseParser::new();
    let events = parser.feed(b"data: hello\n\n");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, None);
    assert_eq!(events[0].data, "hello");
}

#[test]
fn sse_parser_single_event_crlf() {
    let mut parser = SseParser::new();
    let events = parser.feed(b"event: message\r\ndata: {\"id\":1}\r\n\r\n");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.as_deref(), Some("message"));
    assert_eq!(events[0].data, "{\"id\":1}");
}

#[test]
fn sse_parser_multiple_events_in_one_chunk() {
    let mut parser = SseParser::new();
    let events = parser.feed(b"data: a\n\ndata: b\n\n");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].data, "a");
    assert_eq!(events[1].data, "b");
}

#[test]
fn sse_parser_multiline_data_joined_with_newline() {
    let mut parser = SseParser::new();
    let events = parser.feed(b"data: line1\ndata: line2\n\n");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].data, "line1\nline2");
}

#[test]
fn sse_parser_data_across_chunk_boundaries() {
    let mut parser = SseParser::new();
    // First chunk ends mid-line; second completes the event.
    let events = parser.feed(b"data: hel");
    assert!(events.is_empty(), "incomplete event must not be emitted");
    let events = parser.feed(b"lo\n\n");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].data, "hello");
}

#[test]
fn sse_parser_event_field_and_comments_ignored() {
    let mut parser = SseParser::new();
    let events = parser.feed(b": keep-alive\nevent: ping\ndata: hi\n\n");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.as_deref(), Some("ping"));
    assert_eq!(events[0].data, "hi");
}

// ---------------------------------------------------------------------------
// ResponseRouter
// ---------------------------------------------------------------------------

#[tokio::test]
async fn router_dispatch_resolves_pending_request() {
    let router = ResponseRouter::new();
    let (tx, rx) = oneshot::channel();
    router.register(7, tx).await;

    router
        .dispatch(JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id: Some(7),
            result: Some(serde_json::json!({"ok": true})),
            error: None,
        })
        .await;

    let response = rx.await.expect("pending request resolves");
    assert_eq!(response.id, Some(7));
    assert!(response.result.is_some());
}

#[tokio::test]
async fn router_dispatch_notification_is_ignored() {
    let router = ResponseRouter::new();
    let (tx, rx) = oneshot::channel();
    router.register(3, tx).await;

    // A notification (no id) must not resolve the pending request.
    router
        .dispatch(JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id: None,
            result: None,
            error: None,
        })
        .await;

    // Dropping the router drops the pending sender; only then does the
    // receiver observe the channel as closed.
    drop(router);
    assert!(
        rx.await.is_err(),
        "notification must not resolve a pending request"
    );
}

#[tokio::test]
async fn router_fail_all_completes_every_pending() {
    let router = ResponseRouter::new();
    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();
    router.register(1, tx1).await;
    router.register(2, tx2).await;

    router.fail_all("transport died").await;

    for (rx, id) in [(rx1, 1u64), (rx2, 2)] {
        let response = rx.await.expect("failed request resolves");
        assert_eq!(response.id, Some(id));
        let err = response.error.expect("error present");
        assert!(err.message.contains("transport died"), "{}", err.message);
    }
}

// ---------------------------------------------------------------------------
// URL resolution
// ---------------------------------------------------------------------------

#[test]
fn resolve_url_absolute_endpoint_is_kept() {
    let resolved = resolve_url("https://example.com/sse", "https://other.com/message");
    assert_eq!(resolved, "https://other.com/message");
}

#[test]
fn resolve_url_relative_endpoint_joins_against_base() {
    let resolved = resolve_url("https://example.com/sse", "/message?session=abc");
    assert_eq!(resolved, "https://example.com/message?session=abc");
}

#[test]
fn resolve_url_relative_no_leading_slash() {
    let resolved = resolve_url("https://example.com/sse/path", "message");
    // Joining "message" onto ".../sse/path" gives ".../sse/message".
    assert_eq!(resolved, "https://example.com/sse/message");
}

#[test]
fn resolve_url_invalid_base_falls_back_to_endpoint() {
    let resolved = resolve_url("not-a-url", "/message");
    assert_eq!(resolved, "/message");
}

// ---------------------------------------------------------------------------
// json_rpc_id
// ---------------------------------------------------------------------------

#[test]
fn json_rpc_id_extracts_numeric_id() {
    assert_eq!(
        json_rpc_id(r#"{"jsonrpc":"2.0","id":42,"method":"x"}"#),
        Some(42)
    );
}

#[test]
fn json_rpc_id_notification_has_no_id() {
    assert_eq!(json_rpc_id(r#"{"jsonrpc":"2.0","method":"x"}"#), None);
}

#[test]
fn json_rpc_id_malformed_returns_none() {
    assert_eq!(json_rpc_id("not json"), None);
}
