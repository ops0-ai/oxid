//! A tiny HTTP/1.1 stub server whose requests are logged, for tests that need a backend or
//! service on 127.0.0.1 (include it with `#[path = "common/stub.rs"] mod stub;`).

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

/// A request a stub received: method, path with query, headers (lower-case names), body.
#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// A response: status, content type, body.
pub type Response = (u16, &'static str, String);

/// A response with headers of its own (an ETag, `x-amz-version-id`, `x-goog-generation`).
pub type HeadersResponse = (u16, &'static str, String, Vec<(String, String)>);

/// An HTTP/1.1 stub on 127.0.0.1 answering each request with `handler`, logging every one.
pub struct Stub {
    pub port: u16,
    pub log: Arc<Mutex<Vec<Request>>>,
}

impl Stub {
    pub fn start(handler: impl Fn(&Request) -> Response + Send + Sync + 'static) -> Stub {
        Stub::start_with_headers(move |req| {
            let (status, ctype, body) = handler(req);
            (status, ctype, body, Vec::new())
        })
    }

    /// [`Stub::start`] whose `handler` also gives response headers.
    pub fn start_with_headers(
        handler: impl Fn(&Request) -> HeadersResponse + Send + Sync + 'static,
    ) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = Arc::new(Mutex::new(Vec::new()));
        let (log2, handler) = (Arc::clone(&log), Arc::new(handler));
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (log, handler) = (Arc::clone(&log2), Arc::clone(&handler));
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut parts = line.split_whitespace();
                        let (method, path) = (
                            parts.next().unwrap_or("").to_string(),
                            parts.next().unwrap_or("").to_string(),
                        );
                        let mut headers = Vec::new();
                        loop {
                            let mut h = String::new();
                            reader.read_line(&mut h).unwrap();
                            let h = h.trim_end();
                            if h.is_empty() {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':') {
                                headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
                            }
                        }
                        let len: usize = headers
                            .iter()
                            .find(|(k, _)| k == "content-length")
                            .and_then(|(_, v)| v.parse().ok())
                            .unwrap_or(0);
                        let mut body = vec![0; len];
                        reader.read_exact(&mut body).unwrap();
                        // Go's client (OpenTofu's http backend) may send a chunked body.
                        let chunked = (headers.iter()).any(|(k, v)| {
                            k == "transfer-encoding" && v.eq_ignore_ascii_case("chunked")
                        });
                        // A chunk at a time, until the empty one.
                        if chunked {
                            loop {
                                let mut size = String::new();
                                reader.read_line(&mut size).unwrap();
                                let size = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
                                let mut chunk = vec![0; size + 2]; // with its CRLF
                                reader.read_exact(&mut chunk).unwrap();
                                body.extend_from_slice(&chunk[..size]);
                                if size == 0 {
                                    break;
                                }
                            }
                        }
                        let req = Request {
                            method,
                            path,
                            headers,
                            body: String::from_utf8_lossy(&body).into_owned(),
                        };
                        let (status, ctype, body, extra) = handler(&req);
                        log.lock().unwrap().push(req);
                        let mut out = stream.try_clone().unwrap();
                        let extra: String = (extra.iter())
                            .map(|(k, v)| format!("{k}: {v}\r\n"))
                            .collect();
                        let _ = write!(
                            out,
                            "HTTP/1.1 {status} X\r\nContent-Type: {ctype}\r\n{extra}Content-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = out.flush();
                    }
                });
            }
        });
        Stub { port, log }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn requests(&self) -> Vec<Request> {
        self.log.lock().unwrap().clone()
    }
}
