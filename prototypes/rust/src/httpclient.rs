use std::cell::RefCell;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

thread_local! {
    static CONN: RefCell<Option<(String, TcpStream)>> = const { RefCell::new(None) };
}

pub fn post_keepalive(url: &str) -> std::io::Result<()> {
    CONN.with(|slot| {
        let mut borrow = slot.borrow_mut();
        if borrow.as_ref().map(|(u, _)| u != url).unwrap_or(true) {
            *borrow = Some((url.to_string(), connect(url)?));
        }
        let (_, stream) = borrow.as_mut().unwrap();
        let req = request_bytes(url);
        if stream.write_all(&req).is_err() || drain_response(stream).is_err() {
            *borrow = Some((url.to_string(), connect(url)?));
            let (_, stream) = borrow.as_mut().unwrap();
            stream.write_all(&req)?;
            drain_response(stream)?;
        }
        Ok(())
    })
}

fn connect(url: &str) -> std::io::Result<TcpStream> {
    let (host, port, path) = parse_url(url)?;
    let mut stream = TcpStream::connect(format!("{host}:{port}"))?;
    stream.set_read_timeout(Some(Duration::from_millis(500)))?;
    stream.set_write_timeout(Some(Duration::from_millis(500)))?;
    stream.set_nodelay(true)?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}\r\nConnection: keep-alive\r\nContent-Length: 1\r\n\r\nx"
    );
    stream.write_all(req.as_bytes())?;
    drain_response(&mut stream)?;
    Ok(stream)
}

fn request_bytes(url: &str) -> Vec<u8> {
    let (host, _, path) = parse_url(url).unwrap_or(("127.0.0.1".into(), 80, "/".into()));
    format!(
        "POST {path} HTTP/1.1\r\nHost: {host}\r\nConnection: keep-alive\r\nContent-Length: 1\r\n\r\nx"
    )
    .into_bytes()
}

fn parse_url(url: &str) -> std::io::Result<(String, u16, String)> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "url"))?;
    let (authority, path) = match rest.split_once('/') {
        Some((a, p)) => (a, format!("/{p}")),
        None => (rest, "/".to_string()),
    };
    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => (h.to_string(), p.parse().unwrap_or(80)),
        None => (authority.to_string(), 80),
    };
    Ok((host, port, path))
}

fn drain_response(stream: &mut TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; 512];
    let n = stream.read(&mut buf)?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "empty",
        ));
    }
    Ok(())
}