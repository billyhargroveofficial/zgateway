use std::collections::HashSet;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use grammers_session::Session;
use grammers_session::types::{PeerAuth, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_tl_types as tl;
use http_body_util::{BodyExt, Full};
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::sync::watch;

use zgateway::config::{
    Cli, Config, parse_allow_from_csv, parse_bot_id_from_token, parse_cc_connect_toml,
    parse_env_str,
};
use zgateway::format::{format_message, replace_html_br, split_text_with_entities};
use zgateway::inbox::{DONE_RETENTION_SECS, Inbox, Source, event_key};
use zgateway::receiver::Receiver;
use zgateway::server::{MAX_BODY_BYTES, serve_unix, unpack_bytes};
use zgateway::session::FileSession;
use zgateway::transport::{build_reply_markup, is_valid_bot_command, is_yes_str};

fn test_config(dir: &TempDir, cloud_base_url: String) -> Config {
    let mut allow = HashSet::new();
    allow.insert(1001);
    allow.insert(1002);
    Config {
        socket: dir.path().join("api.sock"),
        state_dir: dir.path().to_path_buf(),
        token: "424242:TEST_TOKEN_SECRET".to_string(),
        bot_id: 424242,
        identity: Some("demo_test_bot".to_string()),
        allow_from: allow,
        api_id: 12345,
        api_hash: "0123456789abcdef0123456789abcdef".to_string(),
        check_menu: None,
        cloud_base_url,
    }
}

#[test]
fn config_parses_bot_id_allowlist_env_and_toml() {
    assert_eq!(parse_bot_id_from_token("98765:secret_part").unwrap(), 98765);
    assert!(parse_bot_id_from_token("notanumber:secret").is_err());
    assert!(parse_bot_id_from_token("12345:").is_err());
    assert!(parse_bot_id_from_token("12345").is_err());

    let allow = parse_allow_from_csv(" 101, 202 , 101 ").unwrap();
    assert_eq!(allow.len(), 2);
    assert!(allow.contains(&101));
    assert!(allow.contains(&202));
    assert!(parse_allow_from_csv(" , ").is_err());

    let env_map = parse_env_str(
        r#"
        # comment line
        export TELEGRAM_API_ID="123456"
        TELEGRAM_API_HASH='abcdef123456'
        IGNORED_LINE
        "#,
    );
    assert_eq!(env_map.get("TELEGRAM_API_ID").map(String::as_str), Some("123456"));
    assert_eq!(
        env_map.get("TELEGRAM_API_HASH").map(String::as_str),
        Some("abcdef123456")
    );

    let toml_src = r#"
        [[projects]]
        name = "alpha"
        [[projects.platforms]]
        type = "telegram"
        [projects.platforms.options]
        token = "55555:AAA_BBB"
        allow_from = "11,22"

        [[projects]]
        name = "beta"
        [[projects.platforms]]
        type = "discord"
        [projects.platforms.options]
        token = "unused"
        [[projects.platforms]]
        type = "telegram"
        [projects.platforms.options]
        token = "66666:CCC_DDD"
        allow_from = [33, "44"]
    "#;
    let (tok_a, allow_a) = parse_cc_connect_toml(toml_src, "alpha").unwrap();
    assert_eq!(tok_a, "55555:AAA_BBB");
    assert_eq!(allow_a, HashSet::from([11, 22]));

    let (tok_b, allow_b) = parse_cc_connect_toml(toml_src, "beta").unwrap();
    assert_eq!(tok_b, "66666:CCC_DDD");
    assert_eq!(allow_b, HashSet::from([33, 44]));
}

#[test]
fn config_from_cli_validates_bot_id_mismatch() {
    let dir = TempDir::new().unwrap();
    let cli = Cli {
        socket: dir.path().join("api.sock"),
        state_dir: dir.path().to_path_buf(),
        token: Some("11111:secret".to_string()),
        bot_id: Some(22222),
        identity: None,
        allow_from: Some("1001".to_string()),
        api_id: Some(99),
        api_hash: Some("hash".to_string()),
        cc_connect_config: None,
        project: None,
        api_env_file: None,
        check_menu_user: None,
        check_menu_text: None,
        check_menu_url: None,
        cloud_base_url: "https://api.telegram.org".to_string(),
    };
    assert!(Config::from_cli(cli).is_err());
}

#[test]
fn inbox_deduplication_ack_persistence_and_pruning() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cursor.sqlite");
    let allowed = HashSet::from([1001_i64, 1002_i64]);

    let allowed_msg = json!({
        "update_id": 10,
        "message": {
            "message_id": 500,
            "chat": { "id": 1001, "type": "private" },
            "from": { "id": 1001 },
            "text": "hello"
        }
    });
    let group_msg = json!({
        "update_id": 11,
        "message": {
            "message_id": 501,
            "chat": { "id": 1001, "type": "group" },
            "from": { "id": 1001 },
            "text": "nope"
        }
    });
    let stranger_msg = json!({
        "update_id": 12,
        "message": {
            "message_id": 502,
            "chat": { "id": 9999, "type": "private" },
            "from": { "id": 9999 },
            "text": "nope"
        }
    });
    let cb_event = json!({
        "update_id": 13,
        "callback_query": {
            "id": "q-77",
            "from": { "id": 1002 },
            "message": { "chat": { "id": 1002 }, "message_id": 1 },
            "data": "ok"
        }
    });
    let widget_event = json!({
        "update_id": 14,
        "widget_query": {
            "id": "w-88",
            "from": { "id": 1001 }
        }
    });

    assert_eq!(event_key(&allowed_msg, &allowed).as_deref(), Some("m:1001:500"));
    assert_eq!(event_key(&group_msg, &allowed), None);
    assert_eq!(event_key(&stranger_msg, &allowed), None);
    assert_eq!(event_key(&cb_event, &allowed).as_deref(), Some("c:1002:q-77"));
    assert_eq!(event_key(&widget_event, &allowed).as_deref(), Some("w:w-88"));

    let mut inbox = Inbox::open(&db_path).unwrap();
    inbox
        .offer(
            Source::Cloud,
            vec![allowed_msg.clone(), group_msg, stranger_msg, cb_event],
            &allowed,
        )
        .unwrap();
    assert_eq!(inbox.pending_len(), 2);

    // Offering while unacknowledged must fail.
    assert!(inbox.offer(Source::Direct, vec![], &allowed).is_err());

    let batch = inbox.result();
    let seq1 = batch[0]["update_id"].as_i64().unwrap();
    let seq2 = batch[1]["update_id"].as_i64().unwrap();
    assert!(seq2 == seq1 + 1);

    // Ack first event at t = 1_000_000.
    inbox.ack_at(seq1 + 1, 1_000_000).unwrap();
    assert_eq!(inbox.pending_len(), 1);
    assert_eq!(inbox.cloud_offset(), 11);

    // Ack second event at t = 1_000_000 + DONE_RETENTION_SECS + 10 -> prunes first entry from done.
    inbox
        .ack_at(seq2 + 1, 1_000_000 + DONE_RETENTION_SECS + 10)
        .unwrap();
    assert_eq!(inbox.pending_len(), 0);
    assert_eq!(inbox.cloud_offset(), 14);

    // Cross-source deduplication: same callback_query from Direct must be dropped.
    let dup_cb = json!({
        "update_id": 1,
        "callback_query": {
            "id": "q-77",
            "from": { "id": 1002 },
            "message": { "chat": { "id": 1002 }, "message_id": 1 },
            "data": "ok"
        }
    });
    inbox.offer(Source::Direct, vec![dup_cb], &allowed).unwrap();
    assert_eq!(inbox.pending_len(), 0);
    assert_eq!(inbox.direct_offset(), 2);

    // Reopen SQLite and verify cloud cursor persisted.
    drop(inbox);
    let reopened = Inbox::open(&db_path).unwrap();
    assert_eq!(reopened.cloud_offset(), 14);
    assert_eq!(reopened.direct_offset(), 0);
}

#[tokio::test]
async fn file_session_roundtrip_and_permissions() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bot.grammers.session");

    let session = FileSession::open(&path).unwrap();
    session.set_home_dc_id(4).await.unwrap();
    let mut opt = session.dc_option(4).unwrap().unwrap();
    opt.auth_key = Some([0xAB; 256]);
    session.set_dc_option(&opt).await.unwrap();
    session
        .cache_peer(PeerInfo::User {
            id: 1001,
            auth: Some(PeerAuth::from_hash(777_888)),
            bot: Some(false),
            is_self: Some(false),
        })
        .await
        .unwrap();
    session
        .set_update_state(UpdateState::All(UpdatesState {
            pts: 42,
            qts: 7,
            date: 1_700_000_000,
            seq: 3,
            channels: Vec::new(),
        }))
        .await
        .unwrap();

    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    let reloaded = FileSession::open(&path).unwrap();
    assert_eq!(reloaded.home_dc_id().unwrap(), 4);
    assert_eq!(reloaded.dc_option(4).unwrap().unwrap().auth_key, Some([0xAB; 256]));
    let peer_ref = reloaded
        .peer_ref(PeerId::user_unchecked(1001))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer_ref.auth.hash(), 777_888);
    let state = reloaded.updates_state().await.unwrap();
    assert_eq!(state.pts, 42);
    assert_eq!(state.qts, 7);
}

#[test]
fn formatting_and_utf16_chunk_splitting_never_breaks_surrogates() {
    assert_eq!(
        replace_html_br("a<br>b<BR/>c<br />d"),
        "a\nb\nc\nd"
    );

    let (text, entities) =
        format_message("<b>Hello</b><br/><i>world</i>", Some("HTML"), None, true).unwrap();
    assert_eq!(text, "Hello\nworld");
    assert_eq!(entities.len(), 2);

    let (md_text, md_entities) =
        format_message("**bold** and `code`", Some("Markdown"), None, true).unwrap();
    assert_eq!(md_text, "bold and code");
    assert_eq!(md_entities.len(), 2);

    assert!(format_message("   ", None, None, true).is_err());

    // Unbroken string of 4-byte emoji (each emoji = 2 UTF-16 code units).
    // With max_utf16 = 5, each chunk fits at most 2 emoji (4 UTF-16 units) and never panics or splits a pair.
    let emojis = "😀🎉🚀🔥🌟";
    let span_entity = tl::enums::MessageEntity::Bold(tl::types::MessageEntityBold {
        offset: 2, // starts at 🎉
        length: 6, // covers 🎉🚀🔥 (6 UTF-16 code units)
    });
    let chunks = split_text_with_entities(emojis, &[span_entity], 5);
    assert_eq!(chunks.len(), 3);
    assert_eq!(chunks[0].0, "😀🎉");
    assert_eq!(chunks[1].0, "🚀🔥");
    assert_eq!(chunks[2].0, "🌟");

    // Verify re-offset entities per chunk.
    assert_eq!(chunks[0].1.len(), 1);
    if let tl::enums::MessageEntity::Bold(b) = &chunks[0].1[0] {
        assert_eq!((b.offset, b.length), (2, 2));
    } else {
        panic!("expected bold entity");
    }
    assert_eq!(chunks[1].1.len(), 1);
    if let tl::enums::MessageEntity::Bold(b) = &chunks[1].1[0] {
        assert_eq!((b.offset, b.length), (0, 4));
    } else {
        panic!("expected bold entity");
    }
    assert!(chunks[2].1.is_empty());

    // Newline preference when splitting long Cyrillic + ASCII text.
    let multiline = "Первая строка\nВторая строка\nТретья строка";
    let mchunks = split_text_with_entities(multiline, &[], 20);
    assert_eq!(mchunks[0].0, "Первая строка\n");
    assert_eq!(mchunks[1].0, "Вторая строка\n");
    assert_eq!(mchunks[2].0, "Третья строка");
}

#[test]
fn reply_markup_and_validation_helpers() {
    let valid = json!({
        "inline_keyboard": [
            [
                { "text": "Yes", "callback_data": "yes:1" },
                { "text": "Docs", "url": "https://example.org" }
            ]
        ]
    });
    assert!(build_reply_markup(Some(&valid)).unwrap().is_some());

    let empty = json!({ "inline_keyboard": [] });
    assert!(build_reply_markup(Some(&empty)).unwrap().is_some());

    let bad_kb = json!({ "keyboard": [] });
    assert!(build_reply_markup(Some(&bad_kb)).is_err());

    let bad_btn = json!({ "inline_keyboard": [[{ "text": "No action" }]] });
    assert!(build_reply_markup(Some(&bad_btn)).is_err());

    assert!(is_valid_bot_command("start_1"));
    assert!(!is_valid_bot_command("BadCmd"));
    assert!(!is_valid_bot_command(""));
    assert!(is_yes_str("true"));
    assert!(is_yes_str("1"));
    assert!(!is_yes_str("false"));
}

#[tokio::test]
async fn unpack_urlencoded_and_multipart() {
    let form_body = Bytes::from(
        "chat_id=1001&text=hi&reply_markup=%7B%22inline_keyboard%22%3A%5B%5D%7D",
    );
    let params = unpack_bytes(Some("application/x-www-form-urlencoded"), form_body)
        .await
        .unwrap();
    assert_eq!(params.get_i64("chat_id"), Some(1001));
    assert_eq!(params.get_str("text"), Some("hi"));
    assert!(params.get_json("reply_markup").is_some());

    let boundary = "----zgatewayTestBoundary";
    let mp_body = format!(
        "--{b}\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n1001\r\n\
         --{b}\r\nContent-Disposition: form-data; name=\"commands\"\r\n\r\n[{{\"command\":\"help\",\"description\":\"Help\"}}]\r\n\
         --{b}\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"cat.jpg\"\r\nContent-Type: image/jpeg\r\n\r\nJPGDATA\r\n\
         --{b}--\r\n",
        b = boundary
    );
    let ct = format!("multipart/form-data; boundary={boundary}");
    let mp_params = unpack_bytes(Some(&ct), Bytes::from(mp_body)).await.unwrap();
    assert_eq!(mp_params.get_i64("chat_id"), Some(1001));
    assert_eq!(
        mp_params.get_json("commands").unwrap().as_array().unwrap().len(),
        1
    );
    let photo = mp_params.files.get("photo").unwrap();
    assert_eq!(photo.filename, "cat.jpg");
    assert_eq!(photo.bytes, b"JPGDATA");
}

async fn send_uds_request(
    sock_path: &std::path::Path,
    req: Request<Full<Bytes>>,
) -> (StatusCode, Bytes) {
    let stream = UnixStream::connect(sock_path).await.unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

#[tokio::test]
async fn uds_server_cloud_probe_poll_and_421_fallback() {
    // Start a mock official Telegram Bot API HTTP server.
    let cloud_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cloud_addr: SocketAddr = cloud_listener.local_addr().unwrap();
    let cloud_calls = Arc::new(AtomicUsize::new(0));
    let cloud_calls_srv = Arc::clone(&cloud_calls);

    let cloud_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = cloud_listener.accept().await else {
                break;
            };
            let calls = Arc::clone(&cloud_calls_srv);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let calls = Arc::clone(&calls);
                    async move {
                        let path = req.uri().path().to_string();
                        let _ = req.into_body().collect().await;
                        if path.ends_with("/getMe") {
                            let body = json!({
                                "ok": true,
                                "result": { "id": 424242, "is_bot": true, "username": "demo_test_bot" }
                            });
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                    .unwrap(),
                            );
                        }
                        if path.ends_with("/getUpdates") {
                            let n = calls.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                let body = json!({
                                    "ok": true,
                                    "result": [
                                        {
                                            "update_id": 100,
                                            "message": {
                                                "message_id": 7,
                                                "date": 1700000000,
                                                "chat": { "id": 1001, "type": "private" },
                                                "from": { "id": 1001, "first_name": "Alice" },
                                                "text": "ping"
                                            }
                                        },
                                        {
                                            "update_id": 101,
                                            "message": {
                                                "message_id": 8,
                                                "date": 1700000001,
                                                "chat": { "id": 9999, "type": "private" },
                                                "from": { "id": 9999, "first_name": "Blocked" },
                                                "text": "ignore me"
                                            }
                                        }
                                    ]
                                });
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                    .unwrap());
                            }
                            // Subsequent call returns empty batch.
                            let body = json!({ "ok": true, "result": [] });
                            return Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                                .unwrap());
                        }
                        Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let dir = TempDir::new().unwrap();
    let cfg = test_config(&dir, format!("http://{cloud_addr}"));
    let sock_path = cfg.socket.clone();
    let inbox = Inbox::open(&cfg.cursor_db_path()).unwrap();
    let receiver = Arc::new(Receiver::new(cfg, inbox).unwrap());

    let listener = UnixListener::bind(&sock_path).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(serve_unix(listener, Arc::clone(&receiver), shutdown_rx));

    // 1. Initial /status -> connecting.
    let (code, body) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::GET)
            .uri("http://localhost/status")
            .body(Full::new(Bytes::new()))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let status: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["bot"], "demo_test_bot");
    assert_eq!(status["mode"], "connecting");
    assert_eq!(status["connected"], false);

    // 2. Run one cloud probe -> try_cloud becomes true.
    receiver.probe_once().await;
    assert!(receiver.is_cloud_or_trying());

    // 3. POST /call/getUpdates -> promotes to cloud mode & returns filtered update.
    let (code, body) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::POST)
            .uri("http://localhost/call/getUpdates")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Full::new(Bytes::from("offset=0&timeout=0")))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let resp: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(resp["ok"], true);
    let updates = resp["result"].as_array().unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["message"]["text"], "ping");
    let seq_id = updates[0]["update_id"].as_i64().unwrap();

    // 4. /status now shows mode="cloud", connected=true, pending=1.
    let (code, body) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::GET)
            .uri("http://localhost/status")
            .body(Full::new(Bytes::new()))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let status: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["mode"], "cloud");
    assert_eq!(status["connected"], true);
    assert_eq!(status["pending"], 1);

    // 5. POST /call/sendMessage in cloud mode -> returns 421 Misdirected Request!
    let (code, _) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::POST)
            .uri("http://localhost/call/sendMessage")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Full::new(Bytes::from("chat_id=1001&text=hello")))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::MISDIRECTED_REQUEST);

    // 6. POST /call/getFile for non-MTProto file_id -> returns 421!
    let (code, _) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::POST)
            .uri("http://localhost/call/getFile")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Full::new(Bytes::from("file_id=cloud_file_abc")))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::MISDIRECTED_REQUEST);

    // 7. GET /file/photos/cloud.jpg -> returns 421!
    let (code, _) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::GET)
            .uri("http://localhost/file/photos/cloud.jpg")
            .body(Full::new(Bytes::new()))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::MISDIRECTED_REQUEST);

    // 8. Oversized Content-Length (> 32 MiB) -> returns 413!
    let (code, body) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::POST)
            .uri("http://localhost/call/sendDocument")
            .header(CONTENT_LENGTH, (MAX_BODY_BYTES + 1).to_string())
            .body(Full::new(Bytes::new()))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);
    let err_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err_json["ok"], false);
    assert_eq!(err_json["error_code"], 413);

    // 9. Ack the update via next getUpdates -> pending becomes 0.
    let (code, body) = send_uds_request(
        &sock_path,
        Request::builder()
            .method(Method::POST)
            .uri("http://localhost/call/getUpdates")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Full::new(Bytes::from(format!("offset={}&timeout=0", seq_id + 1))))
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let resp: Value = serde_json::from_slice(&body).unwrap();
    assert!(resp["result"].as_array().unwrap().is_empty());

    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    cloud_task.abort();
}
