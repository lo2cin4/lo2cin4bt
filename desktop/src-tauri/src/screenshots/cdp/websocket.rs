use std::io;
use std::net::Ipv4Addr;

use base64::prelude::*;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use uuid::Uuid;

const MAX_MESSAGE: usize = 96 * 1024 * 1024;
const MAX_UPGRADE: u64 = 8192;
const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

pub(super) struct Socket(BufReader<TcpStream>);

impl Socket {
    pub(super) async fn connect(port: u16, path: &str) -> io::Result<Self> {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
        stream.set_nodelay(true)?;
        let key = BASE64_STANDARD.encode(Uuid::new_v4().as_bytes());
        let expected = BASE64_STANDARD.encode(Sha1::digest(format!("{key}{GUID}")));
        stream.write_all(format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\r\n"
        ).as_bytes()).await?;
        let mut stream = BufReader::new(stream);
        let mut head = Vec::new();
        let mut bounded = (&mut stream).take(MAX_UPGRADE);
        while !head.ends_with(b"\r\n\r\n") {
            if bounded.read_until(b'\n', &mut head).await? == 0 {
                return Err(invalid("Incomplete CDP WebSocket upgrade"));
            }
        }
        let mut headers = [httparse::EMPTY_HEADER; 24];
        let mut response = httparse::Response::new(&mut headers);
        response.parse(&head).map_err(io::Error::other)?;
        let has_header = |name: &str, value: &str, exact: bool| {
            response.headers.iter().any(|header| {
                header.name.eq_ignore_ascii_case(name)
                    && std::str::from_utf8(header.value).is_ok_and(|text| {
                        if exact {
                            text == value
                        } else {
                            text.split(',')
                                .any(|part| part.trim().eq_ignore_ascii_case(value))
                        }
                    })
            })
        };
        if response.code != Some(101)
            || !has_header("Upgrade", "websocket", false)
            || !has_header("Connection", "upgrade", false)
            || !has_header("Sec-WebSocket-Accept", &expected, true)
        {
            return Err(invalid("Invalid CDP WebSocket upgrade"));
        }
        Ok(Self(stream))
    }

    pub(super) async fn send_text(&mut self, body: &[u8]) -> io::Result<()> {
        self.send(1, body).await
    }

    async fn send(&mut self, opcode: u8, body: &[u8]) -> io::Result<()> {
        let nonce = Uuid::new_v4();
        let mask = &nonce.as_bytes()[..4];
        let mut frame = Vec::with_capacity(body.len() + 14);
        frame.push(0x80 | opcode);
        match body.len() {
            len @ 0..=125 => frame.push(0x80 | len as u8),
            len @ 126..=65_535 => {
                frame.push(0xfe);
                frame.extend((len as u16).to_be_bytes());
            }
            len => {
                frame.push(0xff);
                frame.extend((len as u64).to_be_bytes());
            }
        }
        frame.extend(mask);
        frame.extend(body.iter().enumerate().map(|(i, byte)| byte ^ mask[i % 4]));
        self.0.get_mut().write_all(&frame).await
    }

    pub(super) async fn receive_text(&mut self) -> io::Result<Vec<u8>> {
        let mut message = Vec::new();
        let mut fragmented = false;
        loop {
            let first = self.0.read_u8().await?;
            let second = self.0.read_u8().await?;
            let opcode = first & 0xf;
            let fin = first & 0x80 != 0;
            let control = opcode >= 8;
            if first & 0x70 != 0 || second & 0x80 != 0 || (control && (!fin || second > 125)) {
                return Err(invalid("Invalid CDP WebSocket frame"));
            }
            let length = match second {
                126 => u64::from(self.0.read_u16().await?),
                127 => self.0.read_u64().await?,
                length => u64::from(length),
            };
            if length > (MAX_MESSAGE - message.len()) as u64 {
                return Err(invalid("CDP WebSocket message exceeds size limit"));
            }
            let length = length as usize;
            if control {
                let mut data = [0; 125];
                self.0.read_exact(&mut data[..length]).await?;
                match opcode {
                    8 => {
                        let _ = self.send(8, &data[..length]).await;
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "CDP WebSocket closed",
                        ));
                    }
                    9 => self.send(10, &data[..length]).await?,
                    10 => {}
                    _ => return Err(invalid("Unknown CDP WebSocket control")),
                }
                continue;
            }
            if opcode != if fragmented { 0 } else { 1 } {
                return Err(invalid("Unexpected CDP WebSocket opcode"));
            }
            let start = message.len();
            message.resize(start + length, 0);
            self.0.read_exact(&mut message[start..]).await?;
            if fin {
                return Ok(message);
            }
            fragmented = true;
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
