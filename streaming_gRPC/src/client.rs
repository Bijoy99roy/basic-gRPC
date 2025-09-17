use tokio_stream::StreamExt;

use crate::streamdummy::{StreamRequest, stream_service_client::StreamServiceClient};

mod streamdummy {
    tonic::include_proto!("streamdummy");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = StreamServiceClient::connect("http://[::1]:50051").await?;

    let mut resp = client
        .generate_numbers(StreamRequest {
            message: "Start".into(),
        })
        .await?
        .into_inner();

    while let Some(msg) = resp.next().await {
        println!("Server stream: {:?}", msg?);
    }

    let (mut tx, rx) = tokio::sync::mpsc::channel(4);

    tokio::spawn(async move {
        for i in 1..=3 {
            tx.send(StreamRequest {
                message: format!("Msg: {}", i),
            })
            .await
            .unwrap();
        }
    });

    let resp = client
        .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await?;
    println!("Upload response: {:?}", resp.into_inner());

    let (mut tx, rx) = tokio::sync::mpsc::channel(4);
    let mut resp = client
        .chat(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await?
        .into_inner();

    tokio::spawn(async move {
        for word in &["Hello", "from", "Rust!"] {
            tx.send(StreamRequest {
                message: word.to_string(),
            })
            .await
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    });

    while let Some(msg) = resp.next().await {
        println!("Chat got: {:?}", msg?);
    }
    Ok(())
}
