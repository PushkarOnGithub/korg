use std::{collections::HashMap, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc, oneshot};

#[derive(Serialize, Deserialize, Debug)]
pub enum WsMessage {
    Register {
        subdomain: String,
    },
    Registered {
        url: String,
    },
    NewRequest {
        id: u64,
        method: String,
        path: String,
        headers: HashMap<String, String>,
        body_bytes: Vec<u8>,
    },
    Response {
        id: u64,
        status: u16,
        headers: HashMap<String, String>,
        body_bytes: Vec<u8>,
    },
}
pub type WsSender = mpsc::UnboundedSender<Result<warp::ws::Message, warp::Error>>;
pub type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<WsMessage>>>>;
pub type TunnelMap = Arc<Mutex<HashMap<String, WsSender>>>;
