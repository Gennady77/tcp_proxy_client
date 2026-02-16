use std::{borrow::Cow, error::Error};

use tracing::{debug, error, info};
use tokio::{io::{AsyncReadExt, AsyncWriteExt, copy}, net::{TcpListener, TcpStream}};
use tracing::Level;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::DEBUG)
        .init();

    let listener = TcpListener::bind("127.0.0.1:8100").await?;

    loop {
        let (mut client_stream, addr) = listener.accept().await?;

        tokio::spawn(async move {
            let mut buffer = [0u8; 1024];

            match client_stream.read(&mut buffer).await {
                Ok(0) => {
                    info!("Connection closed");
                }
                Ok(n) => {
                    info!("Received from {}", addr);

                    if buffer.starts_with(b"CONNECT") {
                        let request = String::from_utf8_lossy(&buffer[..n]);
                        let first_line = request.lines().next().unwrap_or("");
                        let host = first_line.split_ascii_whitespace().nth(1).unwrap_or("");
                        let parts: Vec<&str> = host.split(":").collect();
                        let addr = parts[0];
                        let port = parts[1];

                        debug!("Proxy host: {}", host);

                        match TcpStream::connect("193.23.200.43:8090").await {
                            Ok(mut server_stream) => {
                                server_stream.write_all(format!("===== {}:{} =====", addr, port).as_bytes()).await.unwrap();

                                let mut buffer = [0u8; 1024];
                                match server_stream.read(&mut buffer).await {
                                    Ok(0) => {
                                        info!("Connection with proxy is closed");
                                    }
                                    Ok(n) => {
                                        match String::from_utf8_lossy(&buffer[..n]).as_ref() {
                                            "Ok" => {
                                                client_stream.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n").await.unwrap();

                                                {
                                                    let (mut read_client, mut write_client) = client_stream.split();
                                                    let (mut read_server, mut write_server) = server_stream.split();

                                                    tokio::select! {
                                                        _ = copy(&mut read_client, &mut write_server) => {},
                                                        _ = copy(&mut read_server, &mut write_client) => {}
                                                    }
                                                }
                                            }
                                            _ => {
                                                error!("Error answer from proxy");
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        error!("Read data from proxy error: {}", e);
                                    }
                                }
                            }
                            Err(err) => {
                                error!("Connect to proxy server error: {}", err);
                            }
                        }
                    }
                }
                Err(_) => {
                    error!("Stream peak error");
                }
            }
        });
    }

    Ok(())
}
