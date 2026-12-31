use crate::ports::{Clock, Received, SystemClock, Transport};
use std::io::ErrorKind;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;
use tp_schema::TsNs;
use tungstenite::http::Uri;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error, HandshakeError, Message, WebSocket};

/// How long one step of connecting may take.
pub const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

type Socket = WebSocket<MaybeTlsStream<TcpStream>>;

/// A real WebSocket connection. The library answers pings with pongs.
pub struct WebSocketTransport {
    url: String,
    /// For each step of connecting, and for sending.
    pub timeout: Duration,
    socket: Option<Socket>,
}

impl WebSocketTransport {
    pub fn new(url: impl Into<String>) -> Self {
        WebSocketTransport { url: url.into(), timeout: ATTEMPT_TIMEOUT, socket: None }
    }

    fn limit_wait(&self, wait: Duration) -> std::io::Result<()> {
        let stream = match self.socket.as_ref().map(WebSocket::get_ref) {
            Some(MaybeTlsStream::Plain(stream)) => stream,
            #[cfg(feature = "tls")]
            Some(MaybeTlsStream::Rustls(stream)) => &stream.sock,
            _ => return Ok(()),
        };
        // Zero is not allowed because it means "wait forever".
        stream.set_read_timeout(Some(wait.max(Duration::from_millis(1))))
    }
}

impl WebSocketTransport {
    /// Opens the TCP connection. The timeouts also apply to the handshake that follows.
    fn reach(&self) -> Result<TcpStream, String> {
        let uri: Uri = self.url.parse().map_err(|e| format!("{}: {e}", self.url))?;
        let host = uri.host().ok_or_else(|| format!("{}: no host", self.url))?;
        let secure = uri.scheme_str() == Some("wss");
        if secure && !cfg!(feature = "tls") {
            return Err("wss needs a build with the tls feature".into());
        }
        let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
        let mut failure = format!("{host}: no address");
        for address in (host, port).to_socket_addrs().map_err(|e| format!("{host}: {e}"))? {
            match TcpStream::connect_timeout(&address, self.timeout) {
                Ok(stream) => {
                    let set = stream
                        .set_nodelay(true)
                        .and_then(|()| stream.set_read_timeout(Some(self.timeout)))
                        .and_then(|()| stream.set_write_timeout(Some(self.timeout)));
                    return set.map(|()| stream).map_err(|e| e.to_string());
                }
                Err(e) => failure = format!("{address}: {e}"),
            }
        }
        Err(failure)
    }
}

fn handshake(url: &str, stream: TcpStream) -> Result<Socket, String> {
    #[cfg(feature = "tls")]
    let answer = tungstenite::client_tls(url, stream);
    #[cfg(not(feature = "tls"))]
    let answer = tungstenite::client(url, MaybeTlsStream::Plain(stream));
    match answer {
        Ok((socket, _)) => Ok(socket),
        Err(HandshakeError::Interrupted(_)) => Err("no answer to the handshake".into()),
        Err(HandshakeError::Failure(e)) => Err(e.to_string()),
    }
}

impl Transport for WebSocketTransport {
    fn connect(&mut self) -> Result<(), String> {
        self.close();
        let stream = self.reach()?;
        self.socket = Some(handshake(&self.url, stream)?);
        Ok(())
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        let socket = self.socket.as_mut().ok_or("not connected")?;
        socket.send(Message::text(text)).map_err(|e| e.to_string())
    }

    fn ping(&mut self) -> Result<(), String> {
        let socket = self.socket.as_mut().ok_or("not connected")?;
        socket.send(Message::Ping(Vec::new().into())).map_err(|e| e.to_string())
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        let wait = Duration::from_nanos(deadline.since(SystemClock.now()).max(0) as u64);
        if let Err(e) = self.limit_wait(wait) {
            return Received::Closed(e.to_string());
        }
        let Some(socket) = self.socket.as_mut() else { return Received::Closed("not connected".into()) };
        match socket.read() {
            Ok(Message::Text(text)) => Received::Message(text.as_bytes().to_vec()),
            Ok(Message::Binary(bytes)) => Received::Message(bytes.to_vec()),
            Ok(Message::Close(frame)) => {
                self.socket = None;
                Received::Closed(
                    frame.map_or("closed by the peer".into(), |f| format!("closed by the peer: {f}")),
                )
            }
            Ok(_) => Received::Alive,
            Err(Error::Io(e)) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                Received::Nothing
            }
            Err(e) => {
                self.socket = None;
                Received::Closed(e.to_string())
            }
        }
    }

    fn close(&mut self) {
        if let Some(mut socket) = self.socket.take() {
            // A failure to send the close frame does not matter.
            let _ = socket.close(None);
            let _ = socket.flush();
        }
    }
}
