use std::io::Write;
use std::net::TcpStream;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("usage: telepath-send <message>");
        std::process::exit(1);
    }
    let message = &args[1];

    let host = std::env::var("TELEPATH_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("TELEPATH_PORT").unwrap_or_else(|_| "9876".to_string());
    let addr = format!("{}:{}", host, port);

    let mut stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error connecting to {}: {}", addr, e);
            std::process::exit(1);
        }
    };

    if writeln!(stream, "SEND").is_err() {
        eprintln!("error sending handshake");
        std::process::exit(1);
    }
    if writeln!(stream, "{}", message).is_err() {
        eprintln!("error sending message");
        std::process::exit(1);
    }
}
