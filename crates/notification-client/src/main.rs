use notify_rust::Notification;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

fn main() {
    let host = std::env::var("TELEPATH_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("TELEPATH_PORT").unwrap_or_else(|_| "9876".to_string());
    let addr = format!("{}:{}", host, port);

    let stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error connecting to {}: {}", addr, e);
            std::process::exit(1);
        }
    };

    if writeln!(&stream, "LOG").is_err() {
        eprintln!("error sending handshake");
        std::process::exit(1);
    }

    let reader = BufReader::new(&stream);
    for line in reader.lines() {
        match line {
            Ok(msg) => {
                if let Err(e) = Notification::new()
                    .summary("telepath")
                    .body(&msg)
                    .show()
                {
                    eprintln!("error showing notification: {}", e);
                }
            }
            Err(_) => {
                eprintln!("disconnected from server");
                break;
            }
        }
    }
}
