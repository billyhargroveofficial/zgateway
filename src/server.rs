use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use multer::Multipart;
use serde_json::{Value, json};
use tokio::net::UnixListener;
use tokio::sync::watch;

use crate::receiver::Receiver;
use crate::transport::{ParamValue, Params, TransportError, UploadedFile};

pub const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
const MAX_MULTIPART_FILES: usize = 12;
const MAX_MULTIPART_FIELDS: usize = 100;

const JSON_DECODED_FIELDS: &[&str] = &[
    "reply_markup",
    "reply_parameters",
    "link_preview_options",
    "entities",
    "caption_entities",
    "rich_message",
    "commands",
    "scope",
];

type BoxResponse = Response<Full<Bytes>>;

pub fn problem_response(code: StatusCode) -> BoxResponse {
    let body = json!({
        "ok": false,
        "error_code": code.as_u16(),
        "description": "Operation unavailable via direct Telegram transport",
    });
    json_response(code, &body)
}

pub fn json_response(code: StatusCode, value: &Value) -> BoxResponse {
    let bytes = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(code)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(bytes)))
        .unwrap()
}

pub fn empty_response(code: StatusCode) -> BoxResponse {
    Response::builder()
        .status(code)
        .body(Full::new(Bytes::new()))
        .unwrap()
}

pub async fn serve_unix(
    listener: UnixListener,
    receiver: Arc<Receiver>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    continue;
                };
                let rec = Arc::clone(&receiver);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| {
                        let rec = Arc::clone(&rec);
                        async move { Ok::<_, Infallible>(handle_request(req, rec).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(io, service)
                        .await;
                });
            }
        }
    }
}

pub async fn handle_request(req: Request<Incoming>, receiver: Arc<Receiver>) -> BoxResponse {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();

    if method == Method::GET && path == "/status" {
        let check = url::form_urlencoded::parse(query.as_bytes())
            .any(|(k, v)| k == "check" && v == "1");
        let status = receiver.status(check).await;
        return json_response(StatusCode::OK, &status);
    }

    if method == Method::POST {
        if let Some(tg_method) = path.strip_prefix("/call/") {
            if !tg_method.is_empty() && !tg_method.contains('/') {
                return dispatch(req, receiver, tg_method.to_string(), String::new()).await;
            }
        }
    }

    if method == Method::GET {
        if let Some(file) = path.strip_prefix("/file/") {
            return dispatch(req, receiver, String::new(), file.to_string()).await;
        }
    }

    empty_response(StatusCode::NOT_FOUND)
}

async fn dispatch(
    req: Request<Incoming>,
    receiver: Arc<Receiver>,
    method: String,
    file: String,
) -> BoxResponse {
    let name = method.to_ascii_lowercase();

    if let Some(cl) = req.headers().get(CONTENT_LENGTH) {
        if let Ok(s) = cl.to_str() {
            if let Ok(len) = s.trim().parse::<usize>() {
                if len > MAX_BODY_BYTES {
                    return problem_response(StatusCode::PAYLOAD_TOO_LARGE);
                }
            }
        }
    }

    let outcome: Result<BoxResponse, TransportError> = async {
        if name == "getupdates" {
            let params = unpack_request(req).await?;
            let result = receiver.poll(&params).await?;
            return Ok(json_response(
                StatusCode::OK,
                &json!({ "ok": true, "result": result }),
            ));
        }

        if name == "getme" {
            if !receiver.transport.is_connected() {
                if receiver.is_cloud_or_trying() {
                    drain_body(req).await;
                    return Ok(empty_response(StatusCode::MISDIRECTED_REQUEST));
                }
                if !receiver.wait_direct_ready(Duration::from_secs(4)).await {
                    drain_body(req).await;
                    return Ok(empty_response(StatusCode::MISDIRECTED_REQUEST));
                }
            }
            drain_body(req).await;
            let result = receiver.transport.call(&method, &Params::default()).await?;
            return Ok(json_response(
                StatusCode::OK,
                &json!({ "ok": true, "result": result }),
            ));
        }

        if file.starts_with("media/") {
            let bytes = receiver.transport.download(&file).await?;
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(bytes)))
                .unwrap());
        }

        if (receiver.is_cloud() || !receiver.transport.is_connected()) && name != "getfile" {
            // Drain the request body before returning 421, even for large multipart uploads.
            drain_body(req).await;
            return Ok(empty_response(StatusCode::MISDIRECTED_REQUEST));
        }

        if !file.is_empty() {
            return Ok(empty_response(StatusCode::MISDIRECTED_REQUEST));
        }

        let params = unpack_request(req).await?;
        if name == "getfile" && !receiver.transport.owns_file(params.get_str("file_id")) {
            return Ok(empty_response(StatusCode::MISDIRECTED_REQUEST));
        }
        let result = receiver.transport.call(&method, &params).await?;
        Ok(json_response(
            StatusCode::OK,
            &json!({ "ok": true, "result": result }),
        ))
    }
    .await;

    match outcome {
        Ok(resp) => resp,
        Err(TransportError::PayloadTooLarge) => problem_response(StatusCode::PAYLOAD_TOO_LARGE),
        Err(e) if e.is_client_error() => problem_response(StatusCode::BAD_REQUEST),
        Err(e) => {
            let short_name: String = name.chars().take(32).collect();
            eprintln!("receiver operation failed {} {}", short_name, e.short_name());
            problem_response(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

async fn drain_body(req: Request<Incoming>) {
    let mut body = req.into_body();
    let mut total = 0usize;
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(f) => {
                if let Some(data) = f.data_ref() {
                    total = total.saturating_add(data.len());
                    if total > MAX_BODY_BYTES {
                        break;
                    }
                }
            }
            Err(_) => break,
        }
    }
}

async fn read_body_limited(req: Request<Incoming>) -> Result<(Option<String>, Bytes), TransportError> {
    let content_type = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);

    let mut body = req.into_body();
    let mut buf = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| TransportError::BadRequest(format!("body read error: {e}")))?;
        if let Some(data) = frame.data_ref() {
            if buf.len().saturating_add(data.len()) > MAX_BODY_BYTES {
                return Err(TransportError::PayloadTooLarge);
            }
            buf.extend_from_slice(data);
        }
    }
    Ok((content_type, buf.freeze()))
}

async fn unpack_request(req: Request<Incoming>) -> Result<Params, TransportError> {
    let (content_type, body) = read_body_limited(req).await?;
    unpack_bytes(content_type.as_deref(), body).await
}

pub async fn unpack_bytes(
    content_type: Option<&str>,
    body: Bytes,
) -> Result<Params, TransportError> {
    let Some(ct) = content_type else {
        return Ok(Params::default());
    };
    let ct_lower = ct.to_ascii_lowercase();

    if ct_lower.starts_with("application/x-www-form-urlencoded") {
        let mut params = Params::default();
        let mut count = 0usize;
        for (k, v) in url::form_urlencoded::parse(&body) {
            count += 1;
            if count > MAX_MULTIPART_FIELDS {
                return Err(TransportError::BadRequest("too many form fields".to_string()));
            }
            insert_form_field(&mut params, k.into_owned(), v.into_owned())?;
        }
        return Ok(params);
    }

    if ct_lower.starts_with("multipart/form-data") {
        let boundary = multer::parse_boundary(ct)
            .map_err(|e| TransportError::BadRequest(format!("invalid multipart boundary: {e}")))?;
        let stream = futures_util::stream::once(async move { Ok::<_, std::io::Error>(body) });
        let mut multipart = Multipart::new(stream, boundary);
        let mut params = Params::default();
        let mut field_count = 0usize;
        let mut file_count = 0usize;

        while let Some(field) = multipart
            .next_field()
            .await
            .map_err(|e| TransportError::BadRequest(format!("multipart error: {e}")))?
        {
            let Some(name) = field.name().map(ToString::to_string) else {
                continue;
            };
            if let Some(filename) = field.file_name().map(ToString::to_string) {
                file_count += 1;
                if file_count > MAX_MULTIPART_FILES {
                    return Err(TransportError::BadRequest("too many uploaded files".to_string()));
                }
                let data = field
                    .bytes()
                    .await
                    .map_err(|e| TransportError::BadRequest(format!("file read error: {e}")))?;
                params.files.insert(
                    name,
                    UploadedFile {
                        filename: if filename.is_empty() {
                            "file".to_string()
                        } else {
                            filename
                        },
                        bytes: data.to_vec(),
                    },
                );
            } else {
                field_count += 1;
                if field_count > MAX_MULTIPART_FIELDS {
                    return Err(TransportError::BadRequest("too many form fields".to_string()));
                }
                let text = field
                    .text()
                    .await
                    .map_err(|e| TransportError::BadRequest(format!("field read error: {e}")))?;
                insert_form_field(&mut params, name, text)?;
            }
        }
        return Ok(params);
    }

    if ct_lower.starts_with("application/json") {
        if body.is_empty() {
            return Ok(Params::default());
        }
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| TransportError::BadRequest(format!("invalid json body: {e}")))?;
        let obj = val
            .as_object()
            .ok_or_else(|| TransportError::BadRequest("json body must be object".to_string()))?;
        let mut params = Params::default();
        for (k, v) in obj {
            match v {
                Value::String(s) => insert_form_field(&mut params, k.clone(), s.clone())?,
                other => {
                    params.fields.insert(k.clone(), ParamValue::Json(other.clone()));
                }
            }
        }
        return Ok(params);
    }

    Ok(Params::default())
}

fn insert_form_field(
    params: &mut Params,
    key: String,
    value: String,
) -> Result<(), TransportError> {
    let trimmed = value.trim();
    if JSON_DECODED_FIELDS.contains(&key.as_str())
        && (trimmed.starts_with('{') || trimmed.starts_with('['))
    {
        let parsed: Value = serde_json::from_str(trimmed)
            .map_err(|e| TransportError::BadRequest(format!("invalid json in {key}: {e}")))?;
        params.fields.insert(key, ParamValue::Json(parsed));
    } else {
        params.fields.insert(key, ParamValue::Text(value));
    }
    Ok(())
}
