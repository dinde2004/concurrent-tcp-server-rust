use std::error::Error;
use tokio::io::{AsyncBufReadExt, BufReader, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::task::{Task, TaskType};

pub trait ServerTrait {
    async fn start_server(
        &self,
        address: String,
        tx: mpsc::Sender<Result<(), Box<dyn Error + Send>>>,
    );
}

pub struct Server;

impl ServerTrait for Server {
    async fn start_server(
        &self,
        address: String,
        tx: mpsc::Sender<Result<(), Box<dyn Error + Send>>>,
    ) {
        println!("Starting the server");
        let listener = match TcpListener::bind(address).await {
            Ok(l) => {
                let _ = tx.send(Ok(())).await;
                l
            }
            Err(e) => {
                println!("here {}", e);
                let _ = tx.send(Err(Box::new(e))).await;
                return;
            }
        };
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    tokio::spawn(async move {
                        Self::handle_connection(stream).await;
                    });
                }
                Err(e) => {
                    eprintln!("Error accepting connection: {}", e);
                }
            }
        }
    }
}

impl Server {
    async fn handle_connection(stream: TcpStream) {
        let mut buf_reader = BufReader::new(stream);
        loop {
            let mut line = String::new();
            match buf_reader.read_line(&mut line).await {
                Ok(0) => {
                    return;
                }
                Ok(_) => {
                    let response = Self::get_task_value(line).await;
                    if let Some(r) = response {
                        buf_reader.get_mut().write_all(&[r]).await.ok();
                    }
                }
                Err(e) => {
                    eprintln!("Unable to get command due to: {}", e);
                    return;
                }
            }
        }
    }

    async fn get_task_value(buf: String) -> Option<u8> {
        let try_parse = async || -> Result<u8, Box<dyn std::error::Error>> {
            let numbers: Vec<&str> = buf.trim().split(':').collect();
            let task_type = numbers.first().unwrap().parse::<u8>()?;
            let seed = numbers.last().unwrap().parse::<u64>()?;

            let result = match TaskType::from_u8(task_type).ok_or("invalid task type")? {
                TaskType::CpuIntensiveTask => {
                    let (res, _) = rayon::join(
                        || Task::execute(task_type, seed),
                        || {}
                    );
                    res
                }
                _ => Task::execute_async(task_type, seed).await,
            };
            Ok(result)
        };

        match try_parse().await {
            Ok(r) => Some(r),
            Err(_) => None
        }
    }
}
