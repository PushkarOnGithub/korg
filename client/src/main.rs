use futures::{SinkExt, StreamExt};
use shared::WsMessage;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_tungstenite::connect_async;
use url::Url;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    pretty_env_logger::init();

    let edge_ws = "ws://127.0.0.1:9000/ws";
    let subdomain = "pushkar".to_string();
    let local_origin = "http://127.0.0.1:8081";

    println!("Agent connecting to {}", edge_ws);
    let url = Url::parse(edge_ws)?;
    let (ws_stream, _resp) = connect_async(url.to_string()).await?;
    println!("Connected to edge websocket.");

    let (mut write, mut read) = ws_stream.split();

    // send Register
    let reg = WsMessage::Register {
        subdomain: subdomain.clone(),
    };
    let txt = serde_json::to_string(&reg)?;
    write.send(tungstenite::Message::Text(txt.into())).await?;

    let write_clone = Arc::new(Mutex::new(write));

    // spawn task to read incoming messages
    // tokio::spawn(async move {
    //     // This clone is left if we want to send other messages asynchronously from here.
    //     let _ = write_clone;
    // });

    while let Some(Ok(msg)) = read.next().await {
        if msg.is_text() {
            match serde_json::from_str::<WsMessage>(msg.to_text().unwrap()) {
                Ok(WsMessage::Registered { url }) => {
                    println!("Registered: {}", url);
                }
                Ok(WsMessage::NewRequest {
                    id,
                    method,
                    path,
                    headers,
                    body_bytes,
                }) => {
                    println!("New Request");
                    println!("ID: {}, Method: {}, Path: {}", id, method, path);
                    println!("Headers: {:?}", headers);
                    println!("Body: {:?}", body_bytes);

                    // spawn worker to handle
                    let write_clone = Arc::clone(&write_clone);

                    let local_origin = local_origin.to_string();
                    tokio::spawn(async move {
                        // build local URL
                        let url = format!("{}{}", local_origin, path);

                        // build reqwest request
                        let client = reqwest::Client::new();
                        let mut req =
                            client.request(method.parse().unwrap_or(reqwest::Method::GET), &url);
                        for (k, v) in headers.iter() {
                            // Ignore Host header override
                            if k.to_lowercase() == "host" {
                                continue;
                            }
                            if let Ok(header_name) = reqwest::header::HeaderName::from_lowercase(
                                k.to_lowercase().as_bytes(),
                            ) {
                                if let Ok(header_value) = reqwest::header::HeaderValue::from_str(v)
                                {
                                    req = req.header(header_name, header_value);
                                }
                            }
                        }
                        if !body_bytes.is_empty() {
                            req = req.body(body_bytes);
                        }
                        let resp = req.send().await;

                        match resp {
                            Ok(r) => {
                                let status = r.status().as_u16();
                                let mut hdrs = HashMap::new();
                                for (k, v) in r.headers().iter() {
                                    if let Ok(vs) = v.to_str() {
                                        hdrs.insert(k.as_str().to_string(), vs.to_string());
                                    }
                                }
                                let bytes = r.bytes().await.unwrap_or_default();

                                let response = WsMessage::Response {
                                    id,
                                    status,
                                    headers: hdrs,
                                    body_bytes: bytes.to_vec(),
                                };
                                let txt = serde_json::to_string(&response).unwrap();
                                if let Err(e) = write_clone
                                    .lock()
                                    .await
                                    .send(tungstenite::Message::Text(txt.into()))
                                    .await
                                {
                                    eprintln!("failed to send response over ws: {}", e);
                                }
                            }
                            Err(e) => {
                                eprintln!("error calling local origin: {}", e);
                                // send back 502
                                let response = WsMessage::Response {
                                    id,
                                    status: 502,
                                    headers: HashMap::new(),
                                    body_bytes: format!("upstream error: {}", e)
                                        .as_bytes()
                                        .to_vec(),
                                };
                                let txt = serde_json::to_string(&response).unwrap();
                                let _ = write_clone
                                    .lock()
                                    .await
                                    .send(tungstenite::Message::Text(txt.into()))
                                    .await;
                            }
                        }
                    });
                }
                other => {
                    println!("ws other: {:?}", other);
                }
            }
        }
    }

    println!("websocket closed.");
    Ok(())
}
