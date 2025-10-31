use futures_util::{SinkExt, StreamExt};
use shared::WsMessage;
use tokio_tungstenite::connect_async;

#[tokio::main]
async fn main() -> tungstenite::Result<()> {
    println!("sending a ws binary message");

    let (ws_stream, _) = connect_async("ws://127.0.0.1:9000/ws").await?;
    let (mut write, mut _read) = ws_stream.split();

    // Send a binary message
    let my_message = WsMessage::Register {
        subdomain: "testsubdomain".to_string(),
    };
    let json = serde_json::to_string(&my_message).unwrap();
    write.send(tungstenite::Message::Text(json.into())).await?;

    Ok(())
}
