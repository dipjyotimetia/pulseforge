use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub struct EchoServer {
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    pub base_url: String,
    listener: TcpListener,
}

impl EchoServer {
    pub fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let base_url = format!("http://{addr}/echo");
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let ln = listener.try_clone()?;
        let handle = thread::spawn(move || {
            ln.set_nonblocking(true).ok();
            while !flag.load(Ordering::Relaxed) {
                match ln.accept() {
                    Ok((s, _)) => {
                        thread::spawn(|| handle_conn(s));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            shutdown,
            handle: Some(handle),
            base_url,
            listener,
        })
    }
}

impl Drop for EchoServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.listener.set_nonblocking(true);
        if let Ok(s) = TcpStream::connect(self.listener.local_addr().unwrap()) {
            drop(s);
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_conn(mut stream: TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = [0u8; 2048];
    let n = stream.read(&mut buf).unwrap_or(0);
    let _ = n;
    let body = b"x";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.write_all(body);
}