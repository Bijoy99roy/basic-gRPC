use std::{fmt::format, os::linux::raw::stat, pin::Pin};

use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, server::ServerStreamingService, transport::Server};

use crate::streamdummy::{
    StreamRequest, StreamResponse,
    stream_service_server::{StreamService, StreamServiceServer},
};

mod streamdummy {
    tonic::include_proto!("streamdummy");
}

#[derive(Default)]
pub struct MyStreamService {}

#[tonic::async_trait]
impl StreamService for MyStreamService {
    type GenerateNumbersStream = Pin<Box<dyn Stream<Item = Result<StreamResponse, Status>> + Send>>;

    async fn generate_numbers(
        &self,
        _req: Request<StreamRequest>,
    ) -> Result<Response<Self::GenerateNumbersStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            for i in 1..=5 {
                let msg = StreamResponse {
                    message: format!("Number {}", i),
                };
                tx.send(Ok(msg)).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn upload(
        &self,
        request: Request<tonic::Streaming<StreamRequest>>,
    ) -> Result<Response<StreamResponse>, Status> {
        let mut stream = request.into_inner();
        let mut count = 0;
        while let Some(Ok(msg)) = stream.next().await {
            println!("Got: {:?}", msg.message);
            count += 1;
        }
        Ok(Response::new(StreamResponse {
            message: format!("Received {} message", count),
        }))
    }

    type ChatStream = Pin<Box<dyn Stream<Item = Result<StreamResponse, Status>> + Send>>;

    async fn chat(
        &self,
        request: Request<tonic::Streaming<StreamRequest>>,
    ) -> Result<Response<Self::ChatStream>, Status> {
        let mut stream = request.into_inner();

        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            while let Some(Ok(msg)) = stream.next().await {
                let reply = StreamResponse {
                    message: format!("Echo: {}", msg.message),
                };
                if tx.send(Ok(reply)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:50051".parse()?;
    let svc = MyStreamService::default();

    println!("Server listening on {}", addr);

    Server::builder()
        .add_service(StreamServiceServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}
