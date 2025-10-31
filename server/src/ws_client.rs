use futures::{SinkExt, StreamExt};
use shared::{PendingMap, TunnelMap, WsMessage};
use tokio::sync::{Mutex, mpsc};

use std::sync::Arc;

pub async fn client_ws(ws: warp::ws::WebSocket, tunnels: TunnelMap, pending: PendingMap) {
    println!("New websocket client connected (agent).");
    let (tx_ws, mut rx_ws) = ws.split();

    // Wrap sink in Arc<Mutex<>> to share between tasks
    let tx_ws = Arc::new(Mutex::new(tx_ws));

    // Channel to send messages to websocket sink
    let (tx, mut rx) = mpsc::unbounded_channel::<Result<warp::ws::Message, warp::Error>>();

    // Clone Arc for send task
    let tx_ws_clone = tx_ws.clone();
    tokio::task::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let mut sink = tx_ws_clone.lock().await;
            if let Err(e) = sink.send(msg.unwrap()).await {
                eprintln!("ws send error: {}", e);
                break;
            }
        }
    });

    // wait for register message first
    while let Some(Ok(msg)) = rx_ws.next().await {
        if msg.is_text() {
            match serde_json::from_str::<WsMessage>(msg.to_str().unwrap()) {
                Ok(WsMessage::Register { subdomain }) => {
                    println!("Agent registered subdomain: {}", subdomain);
                    tunnels.lock().await.insert(subdomain.clone(), tx.clone());

                    let reg = WsMessage::Registered { url: format!("http://{}/", subdomain) };
                    let txt = serde_json::to_string(&reg).unwrap();
                    let _ = tx.send(Ok(warp::ws::Message::text(txt)));
                    break;
                }
                other => {
                    eprintln!("expected Register first, got: {:?}", other);
                }
            }
        }
    }

    // Now spawn a task to process further incoming messages (responses)
    let pending_for_read = pending.clone();
    let mut rx_ws2 = rx_ws;
    tokio::task::spawn(async move {
        while let Some(Ok(msg)) = rx_ws2.next().await {
            if msg.is_text() {
                if let Ok(wm) = serde_json::from_str::<WsMessage>(msg.to_str().unwrap()) {
                    match wm {
                        WsMessage::Response { id, .. } => {
                            let mut p = pending_for_read.lock().await;
                            if let Some(tx) = p.remove(&id) {
                                let _ = tx.send(wm);
                            } else {
                                eprintln!("no pending request for id {}", id);
                            }
                        }
                        other => {
                            println!("ws incoming (non-response): {:?}", other);
                        }
                    }
                }
            }
        }
        println!("Agent websocket closed (reader).");
    });
}