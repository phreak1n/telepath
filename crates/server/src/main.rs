use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

fn main() {
    let port = std::env::var("TELEPATH_PORT").unwrap_or_else(|_| "9876".to_string());
    let addr = format!("0.0.0.0:{}", port);
    let listener = TcpListener::bind(&addr).expect("Failed to bind to address");
    let log_clients: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));

    eprintln!("telepath-server listening on {}", addr);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let clients = Arc::clone(&log_clients);
                std::thread::spawn(move || handle_client(stream, clients));
            }
            Err(e) => eprintln!("accept error: {}", e),
        }
    }
}

fn handle_client(stream: TcpStream, log_clients: Arc<Mutex<Vec<TcpStream>>>) {
    let peer = stream.peer_addr().ok();
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        return;
    }

    match line.trim() {
        "SEND" => {
            let mut message = String::new();
            if reader.read_line(&mut message).is_err() {
                return;
            }
            let message = message.trim().to_string();
            if message.is_empty() {
                return;
            }
            let mut clients = log_clients.lock().unwrap();
            clients.retain(|mut c| writeln!(c, "{}", message).is_ok());
            if let Some(addr) = peer {
                eprintln!("relayed from {}: {}", addr, message);
            }
        }
        "LOG" => {
            drop(reader);
            log_clients.lock().unwrap().push(stream);
            if let Some(addr) = peer {
                eprintln!("log client connected: {}", addr);
            }
        }
        _ => {
            if let Some(addr) = peer {
                eprintln!("unknown client type from {}", addr);
            }
        }
    }
}
