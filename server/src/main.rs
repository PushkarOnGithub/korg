use server::ws_client::client_ws;
use shared::{PendingMap, TunnelMap, WsMessage};
use std::convert::Infallible;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{Mutex, oneshot};
use tokio::time::{Duration, timeout};
use warp::Filter;
use warp::reply::Reply;

#[tokio::main]
async fn main() {
    pretty_env_logger::init();

    let tunnels: TunnelMap = Arc::new(Mutex::new(HashMap::new())); // edge → agent
    let pending: PendingMap = Arc::new(Mutex::new(HashMap::new())); // agent → edge 
    let id_ctr = Arc::new(AtomicU64::new(1));

    // websocket route
    let t1 = tunnels.clone();
    let p1 = pending.clone();
    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(with_tunnels(t1))
        .and(with_pending(p1))
        .map(|ws: warp::ws::Ws, tunnels, pending| {
            ws.on_upgrade(move |socket| client_ws(socket, tunnels, pending))
        });

    // proxy route - catch all; use /t/{subdomain}/... OR Host header subdomain.localhost
    let tunnels2 = tunnels.clone();
    let pending2 = pending.clone();
    let id_ctr2 = id_ctr.clone();
    let proxy = warp::any()
        .and(warp::method())
        .and(warp::header::optional::<String>("host"))
        .and(warp::path::full())
        .and(warp::header::headers_cloned())
        .and(warp::body::bytes())
        .and(with_tunnels(tunnels2))
        .and(with_pending(pending2))
        .and(with_id_ctr(id_ctr2))
        .and_then(proxy_handler);

    let routes = ws_route.or(proxy);

    println!("Edge server running at http://127.0.0.1:9000");
    warp::serve(routes).run(([127, 0, 0, 1], 9000)).await;
}

fn with_tunnels(t: TunnelMap) -> impl Filter<Extract = (TunnelMap,), Error = Infallible> + Clone {
    warp::any().map(move || t.clone())
}
fn with_pending(p: PendingMap) -> impl Filter<Extract = (PendingMap,), Error = Infallible> + Clone {
    warp::any().map(move || p.clone())
}
fn with_id_ctr(
    c: Arc<AtomicU64>,
) -> impl Filter<Extract = (Arc<AtomicU64>,), Error = Infallible> + Clone {
    warp::any().map(move || c.clone())
}

async fn proxy_handler(
    method: warp::http::Method,
    host: Option<String>,
    full_path: warp::path::FullPath,
    headers: warp::http::HeaderMap,
    body: bytes::Bytes,
    tunnels: TunnelMap,
    pending: PendingMap,
    id_ctr: Arc<AtomicU64>,
) -> Result<impl warp::Reply, Infallible> {
    println!("inside proxy_handler");
    println!("method: {:?}", method);
    println!("host: {:?}", host);
    println!("full_path: {:?}", full_path.as_str());
    println!("headers: {:?}", headers);
    println!("body: {:?}", body);

    // Extract subdomain: prefer /t/{sub}/rest, otherwise Host header like sub.localhost
    let full = full_path.as_str().to_string();
    let mut segments = full.trim_start_matches('/').split('/').collect::<Vec<_>>();

    let sub_opt = if segments.len() >= 2 && segments[0] == "t" {
        Some(segments[1].to_string())
    } else if let Some(h) = host {
        // parse host like sub.localhost or sub.example
        let parts: Vec<&str> = h.split(':').collect();
        let host_only = parts[0];
        let comps: Vec<&str> = host_only.split('.').collect();
        if comps.len() >= 2 {
            Some(host_only.to_string())
        } else {
            None
        }
    } else {
        None
    };

    let subdomain = match sub_opt {
        Some(s) => s,
        None => {
            return Ok(warp::reply::with_status(
                "No subdomain in path or Host header. Use /t/{subdomain}/...".to_string(),
                warp::http::StatusCode::BAD_REQUEST,
            )
            .into_response());
        }
    };

    // find tunnel
    let tunnels_map = tunnels.lock().await;
    let sender_opt = tunnels_map.get(&subdomain).cloned();
    println!("Found subdomain in the map: {}", subdomain);
    drop(tunnels_map);

    let sender = match sender_opt {
        Some(s) => s,
        None => {
            let response = File::open("server/src/no-tunnel.html")
                .and_then(|mut f| {
                    let mut contents = String::new();
                    f.read_to_string(&mut contents).map(|_| contents)
                })
                .unwrap_or_else(|_| "No active tunnel for this subdomain".to_string());
            return Ok(warp::reply::html(response).into_response());
        }
    };

    // build headers map
    let mut hdr_map = HashMap::new();
    for (k, v) in headers.iter() {
        if let Ok(vs) = v.to_str() {
            hdr_map.insert(k.as_str().to_string(), vs.to_string());
        }
    }

    // build request path (remove /t/{subdomain} prefix if present)
    let request_path = if segments.len() >= 2 && segments[0] == "t" {
        // reconstruct path after /t/{sub}
        let rest = segments.split_off(2).join("/");
        format!("/{}", rest)
    } else {
        full.clone()
    };

    // assign id & insert pending
    let id = id_ctr.fetch_add(1, Ordering::Relaxed);
    let (tx_res, rx_res) = oneshot::channel();
    pending.lock().await.insert(id, tx_res);

    let newreq = WsMessage::NewRequest {
        id,
        method: method.to_string(),
        path: request_path,
        headers: hdr_map,
        body_bytes: body.to_vec(),
    };
    let txt = serde_json::to_string(&newreq).unwrap();

    // send to agent
    if sender.send(Ok(warp::ws::Message::text(txt))).is_err() {
        // failed to send
        pending.lock().await.remove(&id);
        return Ok(warp::reply::with_status(
            "Failed to send to agent".to_string(),
            warp::http::StatusCode::BAD_GATEWAY,
        )
        .into_response());
    }

    // wait for response with timeout
    let resp: warp::reply::Response = match timeout(Duration::from_secs(20), rx_res).await {
        Ok(Ok(WsMessage::Response {
            status,
            headers,
            body_bytes,
            ..
        })) => {
            let mut r = warp::reply::Response::new(body_bytes.into());
            *r.status_mut() =
                warp::http::StatusCode::from_u16(status).unwrap_or(warp::http::StatusCode::OK);

            for (k, v) in headers.iter() {
                if let (Ok(kh), Ok(vh)) = (
                    k.parse::<warp::http::header::HeaderName>(),
                    v.parse::<warp::http::HeaderValue>(),
                ) {
                    r.headers_mut().insert(kh, vh);
                }
            }

            r
        }

        _ => {
            pending.lock().await.remove(&id);
            warp::reply::with_status(
                "Upstream timeout or error",
                warp::http::StatusCode::GATEWAY_TIMEOUT,
            )
            .into_response()
        }
    };

    Ok(resp)
}
