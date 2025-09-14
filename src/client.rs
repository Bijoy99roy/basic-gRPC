use crate::hello_world::{HelloRequest, greeter_client::GreeterClient};

pub mod hello_world {
    tonic::include_proto!("helloworld");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dst = "http://[::1]:50051".to_string();
    let mut client = GreeterClient::connect(dst).await?;
    let message = tonic::Request::new(HelloRequest {
        name: "Bijoy".into(),
    });

    let response = client.say_hello(message).await?;
    println!("Response={:?}", response.into_inner().message);
    Ok(())
}
