use std::env;
use std::time::Duration;

use futures_util::future;
use rust_irc::{IrcClient, IrcConfig, ServerConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::sleep;

const TELEPATH_RECONNECT_DELAY: Duration = Duration::from_secs(5);
const IRC_RECONNECT_BASE: Duration = Duration::from_secs(1);
const IRC_RECONNECT_MAX: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct Config {
    telepath_host: String,
    telepath_port: u16,
    irc_host: String,
    irc_port: u16,
    irc_nick: String,
    irc_channel: String,
    irc_sasl_user: Option<String>,
    irc_sasl_pass: Option<String>,
}

fn load_config() -> Config {
    let telepath_host = env::var("TELEPATH_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let telepath_port = env::var("TELEPATH_PORT")
        .unwrap_or_else(|_| "9876".into())
        .parse()
        .expect("TELEPATH_PORT must be a valid port number");
    let irc_host = env::var("IRC_HOST").expect("IRC_HOST must be set");
    let irc_port = env::var("IRC_PORT")
        .unwrap_or_else(|_| "6667".into())
        .parse()
        .expect("IRC_PORT must be a valid port number");
    let irc_nick = env::var("IRC_NICK").expect("IRC_NICK must be set");
    let irc_channel = env::var("IRC_CHANNEL").expect("IRC_CHANNEL must be set");
    let irc_sasl_user = env::var("IRC_SASL_USER").ok();
    let irc_sasl_pass = env::var("IRC_SASL_PASS").ok();

    Config {
        telepath_host,
        telepath_port,
        irc_host,
        irc_port,
        irc_nick,
        irc_channel,
        irc_sasl_user,
        irc_sasl_pass,
    }
}

async fn connect_irc(cfg: &Config) -> Result<IrcClient, rust_irc::IrcError> {
    let server = ServerConfig::new(&cfg.irc_host, cfg.irc_port);
    let mut config = IrcConfig::new(server, &cfg.irc_nick);
    if let (Some(user), Some(pass)) = (&cfg.irc_sasl_user, &cfg.irc_sasl_pass) {
        config = config.with_sasl(user, pass);
    }
    let client = IrcClient::connect(config).await?;
    client.join_channel(&cfg.irc_channel).await?;
    Ok(client)
}

async fn irc_loop(
    cfg: Config,
    mut rx: tokio::sync::mpsc::Receiver<String>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut delay = IRC_RECONNECT_BASE;
    loop {
        let client = match connect_irc(&cfg).await {
            Ok(c) => {
                eprintln!("connected to IRC");
                delay = IRC_RECONNECT_BASE;
                c
            }
            Err(e) => {
                eprintln!("irc connection failed: {}; retrying in {:?}", e, delay);
                tokio::select! {
                    _ = sleep(delay) => {}
                    _ = shutdown.changed() => return,
                }
                delay = (delay * 2).min(IRC_RECONNECT_MAX);
                continue;
            }
        };

        loop {
            tokio::select! {
                msg = rx.recv() => {
                    match msg {
                        Some(text) => {
                            if let Err(e) = client.send_message(&cfg.irc_channel, &text).await {
                                eprintln!("irc send error: {}", e);
                                break;
                            }
                        }
                        None => return,
                    }
                }
                _ = shutdown.changed() => return,
            }
        }
    }
}

async fn telepath_loop(
    cfg: Config,
    tx: tokio::sync::mpsc::Sender<String>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let addr = format!("{}:{}", cfg.telepath_host, cfg.telepath_port);
        let stream = loop {
            match TcpStream::connect(&addr).await {
                Ok(s) => break s,
                Err(e) => {
                    eprintln!(
                        "telepath connection failed: {}; retrying in {:?}",
                        e, TELEPATH_RECONNECT_DELAY
                    );
                    tokio::select! {
                        _ = sleep(TELEPATH_RECONNECT_DELAY) => {}
                        _ = shutdown.changed() => return,
                    }
                }
            }
        };

        let (read_half, mut write_half) = tokio::io::split(stream);
        if let Err(e) = write_half.write_all(b"LOG\n").await {
            eprintln!("error sending telepath handshake: {}", e);
            tokio::select! {
                _ = sleep(TELEPATH_RECONNECT_DELAY) => {}
                _ = shutdown.changed() => return,
            }
            continue;
        }

        let mut lines = BufReader::new(read_half).lines();
        loop {
            tokio::select! {
                line = lines.next_line() => {
                    match line {
                        Ok(Some(msg)) => {
                            if tx.send(format!("[telepath] {}", msg)).await.is_err() {
                                return;
                            }
                        }
                        Ok(None) => {
                            eprintln!("telepath disconnected");
                            break;
                        }
                        Err(e) => {
                            eprintln!("telepath read error: {}", e);
                            break;
                        }
                    }
                }
                _ = shutdown.changed() => return,
            }
        }

        tokio::select! {
            _ = sleep(TELEPATH_RECONNECT_DELAY) => {}
            _ = shutdown.changed() => return,
        }
    }
}

#[tokio::main]
async fn main() {
    eprintln!("starting irc bridge");

    let cfg = load_config();
    let (tx, rx) = tokio::sync::mpsc::channel(100);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for ctrl-c");
        eprintln!("shutting down...");
        let _ = signal_tx.send(true);
    });

    let telepath_cfg = cfg.clone();
    let telepath = tokio::spawn(telepath_loop(telepath_cfg, tx, shutdown_rx.clone()));
    let irc = tokio::spawn(irc_loop(cfg, rx, shutdown_rx.clone()));

    let _ = future::join(telepath, irc).await;
}
