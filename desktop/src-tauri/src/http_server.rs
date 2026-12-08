//! HTTP/1.1 loopback listener. Hyper handles the upstream connection. Its
//! server feature requires httpdate, which is absent from the offline cache.
//! Serve one request per socket, except when transferring it to an upgrade.

use std::io;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body, Frame};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{upgrade, Method, Request, StatusCode, Version};
use hyper_util::rt::TokioIo;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::net::TcpStream;

use crate::gateway::{self, BoxError, Gateway, GatewayBody, GatewayResponse};

const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_HEADERS: usize = 100;
const BLOCK_SIZE: usize = 16 * 1024;

#[derive(Clone, Copy)]
enum Framing {
    Empty,
    Sized(u64),
    Chunked,
}

pub(crate) async fn serve_connection(stream: TcpStream, gateway: &Gateway) -> Result<(), BoxError> {
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let mut reader = Some(BufReader::new(reader));
    let parsed = tokio::time::timeout(
        Duration::from_secs(10),
        read_request(reader.as_mut().unwrap()),
    )
    .await?;
    let request = match parsed {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => {
            let response = gateway::error(StatusCode::BAD_REQUEST, error.to_string());
            return write_response(&mut writer, response, false, Version::HTTP_11).await;
        }
    };
    let framing = match request_framing(request.headers()) {
        Ok(framing) => framing,
        Err(error) => {
            let response = gateway::error(StatusCode::BAD_REQUEST, error.to_string());
            return write_response(&mut writer, response, false, request.version()).await;
        }
    };
    let upgrade_requested = request.method() == Method::GET
        && matches!(framing, Framing::Empty)
        && gateway::requests_upgrade(request.headers());
    let head = request.method() == Method::HEAD;
    let version = request.version();
    if request.headers().contains_key(header::EXPECT) {
        if request.headers()[header::EXPECT]
            .as_bytes()
            .eq_ignore_ascii_case(b"100-continue")
        {
            writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        } else {
            let response =
                gateway::error(StatusCode::EXPECTATION_FAILED, "Unsupported Expect header.");
            return write_response(&mut writer, response, head, version).await;
        }
    }
    let mut request = request.map(|()| match framing {
        Framing::Empty => Full::<Bytes>::default()
            .map_err(|never| match never {})
            .boxed_unsync(),
        framing => request_body(reader.take().unwrap(), framing),
    });
    request.headers_mut().remove(header::EXPECT);
    if !upgrade_requested {
        request.headers_mut().remove(header::UPGRADE);
    }
    let mut response = gateway.handle(request).await;
    if upgrade_requested && response.status() == StatusCode::SWITCHING_PROTOCOLS {
        if let Some(stream) = response.extensions_mut().remove::<crate::scheduler::BatchStream>() {
            write_response(&mut writer, response, head, version).await?;
            return batch_socket(reader.take().unwrap(), writer, stream).await;
        }
        let upgrade = upgrade::on(&mut response);
        write_response(&mut writer, response, head, version).await?;
        let mut downstream = reader.take().unwrap();
        let (mut up_read, mut up_write) = tokio::io::split(TokioIo::new(upgrade.await?));
        tokio::try_join!(
            copy_and_shutdown(&mut downstream, &mut up_write),
            copy_and_shutdown(&mut up_read, &mut writer),
        )?;
    } else {
        write_response(&mut writer, response, head, version).await?;
    }
    Ok(())
}

async fn batch_socket(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    mut stream: crate::scheduler::BatchStream,
) -> Result<(), BoxError> {
    let (control, mut frames) = tokio::sync::mpsc::channel(8);
    let receive = async move {
        while let Some((opcode, message)) = websocket_control(&mut reader).await? {
            if control.send((opcode, message)).await.is_err() || opcode == 8 {
                break;
            }
        }
        Ok::<_, io::Error>(())
    };
    let send = async {
        let mut cursor = None;
        loop {
            let Some(events) = stream.page(&mut cursor) else {
                websocket_frame(&mut writer, 8, &1000u16.to_be_bytes()).await?;
                break;
            };
            for event in events {
                websocket_frame(&mut writer, 1, &serde_json::to_vec(&event)?).await?;
            }
            tokio::select! {
                frame = frames.recv() => match frame {
                    Some((8, message)) => {
                        websocket_frame(&mut writer, 8, &message).await?;
                        break;
                    }
                    Some((9, message)) => websocket_frame(&mut writer, 10, &message).await?,
                    _ => break,
                },
                changed = stream.changed() => if !changed { break },
            }
        }
        writer.shutdown().await?;
        Ok::<_, BoxError>(())
    };
    tokio::pin!(receive, send);
    tokio::select! {
        result = &mut send => result,
        result = &mut receive => {
            result?;
            send.await
        }
    }
}

async fn websocket_control(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Option<(u8, Vec<u8>)>> {
    loop {
        let mut header = [0; 2];
        match reader.read_exact(&mut header).await {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error),
        }
        let opcode = header[0] & 0xf;
        let short_len = header[1] & 0x7f;
        if header[0] & 0x70 != 0 || header[1] & 0x80 == 0
            || !matches!(opcode, 0 | 1 | 2 | 8 | 9 | 10)
            || (opcode >= 8 && (header[0] & 0x80 == 0 || short_len > 125))
        {
            return Err(invalid("Invalid client WebSocket frame."));
        }
        let length = match short_len {
            126 => u64::from(reader.read_u16().await?),
            127 => reader.read_u64().await?,
            length => u64::from(length),
        };
        if length > 64 * 1024 || (opcode == 8 && length == 1) {
            return Err(invalid("Invalid client WebSocket frame length."));
        }
        let mut mask = [0; 4];
        reader.read_exact(&mut mask).await?;
        let mut body = vec![0; length as usize];
        reader.read_exact(&mut body).await?;
        if matches!(opcode, 8 | 9) {
            for (index, byte) in body.iter_mut().enumerate() {
                *byte ^= mask[index % mask.len()];
            }
            return Ok(Some((opcode, body)));
        }
    }
}

async fn websocket_frame(
    writer: &mut (impl AsyncWrite + Unpin), opcode: u8, body: &[u8],
) -> io::Result<()> {
    writer.write_u8(0x80 | opcode).await?;
    match body.len() {
        0..=125 => writer.write_u8(body.len() as u8).await?,
        126..=65535 => {
            writer.write_u8(126).await?;
            writer.write_u16(body.len() as u16).await?;
        }
        _ => {
            writer.write_u8(127).await?;
            writer.write_u64(body.len() as u64).await?;
        }
    }
    writer.write_all(body).await
}

async fn copy_and_shutdown(
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> io::Result<()> {
    tokio::io::copy(reader, writer).await?;
    writer.shutdown().await
}

// A bounded CRLF reader leaves any already-buffered body or upgrade bytes
// in place. There is no unbounded read_until on client-controlled input.
async fn append_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    output: &mut Vec<u8>,
    limit: usize,
) -> io::Result<bool> {
    let start = output.len();
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return if output.len() == start {
                Ok(false)
            } else {
                Err(invalid("Incomplete HTTP line."))
            };
        }
        let newline = chunk.iter().position(|&byte| byte == b'\n');
        let count = newline.map_or(chunk.len(), |offset| offset + 1);
        if output.len() + count > limit {
            return Err(invalid("HTTP line or headers exceed the size limit."));
        }
        output.extend_from_slice(&chunk[..count]);
        reader.consume(count);
        if newline.is_some() {
            if output[start..].ends_with(b"\r\n") {
                return Ok(true);
            }
            return Err(invalid("HTTP lines must end with CRLF."));
        }
    }
}

async fn read_request(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Option<Request<()>>> {
    let mut bytes = Vec::new();
    if !append_line(reader, &mut bytes, MAX_HEADER_BYTES).await? {
        return Ok(None);
    }
    loop {
        let offset = bytes.len();
        if !append_line(reader, &mut bytes, MAX_HEADER_BYTES).await? {
            return Err(invalid("Incomplete request headers."));
        }
        if &bytes[offset..] == b"\r\n" {
            break;
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut parsed = httparse::Request::new(&mut headers);
    if !parsed
        .parse(&bytes)
        .map_err(io::Error::other)?
        .is_complete()
    {
        return Err(invalid("Incomplete request headers."));
    }
    let version = if parsed.version == Some(1) {
        Version::HTTP_11
    } else {
        Version::HTTP_10
    };
    let target = parsed
        .path
        .ok_or_else(|| invalid("Missing request target."))?;
    if !target.starts_with('/') || target.starts_with("//") || target.contains('#') {
        return Err(invalid("Expected an origin-form request target."));
    }
    let mut request = Request::builder()
        .version(version)
        .method(
            parsed
                .method
                .ok_or_else(|| invalid("Missing request method."))?,
        )
        .uri(target);
    for field in parsed.headers {
        request = request.header(field.name, field.value);
    }
    request.body(()).map(Some).map_err(io::Error::other)
}

fn request_framing(headers: &HeaderMap) -> io::Result<Framing> {
    let length = headers.get_all(header::CONTENT_LENGTH);
    let encoding = headers.get_all(header::TRANSFER_ENCODING);
    if let Some(encoding_value) = encoding.iter().next() {
        if length.iter().next().is_some()
            || encoding.iter().count() != 1
            || !encoding_value.as_bytes().eq_ignore_ascii_case(b"chunked")
        {
            return Err(invalid("Invalid or unsupported request transfer encoding."));
        }
        return Ok(Framing::Chunked);
    }
    let Some(length_value) = length.iter().next() else {
        return Ok(Framing::Empty);
    };
    if length.iter().count() != 1
        || length_value.as_bytes().is_empty()
        || !length_value.as_bytes().iter().all(u8::is_ascii_digit)
    {
        return Err(invalid("Invalid request Content-Length."));
    }
    match length_value
        .to_str()
        .ok()
        .and_then(|length| length.parse().ok())
    {
        Some(0) => Ok(Framing::Empty),
        Some(length) => Ok(Framing::Sized(length)),
        None => Err(invalid("Invalid request Content-Length.")),
    }
}

fn request_body(
    mut reader: impl AsyncBufRead + Unpin + Send + 'static,
    framing: Framing,
) -> GatewayBody {
    let frames = async_stream::try_stream! {
        let mut line = Vec::new();
        let mut remaining = if let Framing::Sized(size) = framing { size } else { 0 };
        let chunked = matches!(framing, Framing::Chunked);
        loop {
            if chunked {
                line.clear();
                if !append_line(&mut reader, &mut line, MAX_HEADER_BYTES).await? {
                    Err(invalid("Incomplete chunk header."))?;
                }
                let size = match httparse::parse_chunk_size(&line) {
                    Ok(httparse::Status::Complete((end, size))) if end == line.len() => size,
                    _ => Err(invalid("Invalid chunk header."))?,
                };
                if size == 0 {
                    let trailers = read_trailers(&mut reader).await?;
                    if !trailers.is_empty() {
                        yield Frame::trailers(trailers);
                    }
                    break;
                }
                remaining = size;
            }
            while remaining != 0 {
                let mut block = vec![0; remaining.min(BLOCK_SIZE as u64) as usize];
                let count = reader.read(&mut block).await?;
                if count == 0 {
                    Err(invalid("Incomplete request body."))?;
                }
                block.truncate(count);
                remaining -= count as u64;
                yield Frame::data(Bytes::from(block));
            }
            if !chunked {
                break;
            }
            let mut end = [0; 2];
            reader.read_exact(&mut end).await?;
            if &end != b"\r\n" {
                Err(invalid("Invalid chunk terminator."))?;
            }
        }
    };
    StreamBody::new(Box::pin(frames)).boxed_unsync()
}

async fn read_trailers(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<HeaderMap> {
    let mut bytes = Vec::new();
    loop {
        let offset = bytes.len();
        if !append_line(reader, &mut bytes, MAX_HEADER_BYTES).await? {
            return Err(invalid("Incomplete request trailers."));
        }
        if &bytes[offset..] == b"\r\n" {
            break;
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let status = httparse::parse_headers(&bytes, &mut headers).map_err(io::Error::other)?;
    let httparse::Status::Complete((_, fields)) = status else {
        return Err(invalid("Incomplete request trailers."));
    };
    let mut trailers = HeaderMap::new();
    for field in fields {
        let name = HeaderName::from_bytes(field.name.as_bytes()).map_err(io::Error::other)?;
        if matches!(
            name,
            header::CONTENT_LENGTH
                | header::HOST
                | header::TRANSFER_ENCODING
                | header::CONNECTION
                | header::UPGRADE
        ) {
            return Err(invalid("Prohibited request trailer."));
        }
        trailers.append(
            name,
            HeaderValue::from_bytes(field.value).map_err(io::Error::other)?,
        );
    }
    Ok(trailers)
}

async fn write_response(
    writer: &mut (impl AsyncWrite + Unpin),
    response: GatewayResponse,
    head: bool,
    version: Version,
) -> Result<(), BoxError> {
    let (mut parts, mut body) = response.into_parts();
    let no_body = head
        || parts.status.is_informational()
        || matches!(
            parts.status,
            StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED | StatusCode::RESET_CONTENT
        );
    let chunked = if !no_body && !parts.headers.contains_key(header::CONTENT_LENGTH) {
        if let Some(length) = body.size_hint().exact() {
            parts
                .headers
                .insert(header::CONTENT_LENGTH, HeaderValue::from(length));
            false
        } else if version == Version::HTTP_11 {
            parts.headers.insert(
                header::TRANSFER_ENCODING,
                HeaderValue::from_static("chunked"),
            );
            true
        } else {
            false
        }
    } else {
        false
    };
    if parts.status != StatusCode::SWITCHING_PROTOCOLS {
        parts
            .headers
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    let protocol = if version == Version::HTTP_10 {
        "HTTP/1.0"
    } else {
        "HTTP/1.1"
    };
    let mut headers = format!(
        "{protocol} {} {}\r\n",
        parts.status.as_u16(),
        parts.status.canonical_reason().unwrap_or("")
    )
    .into_bytes();
    append_headers(&mut headers, &parts.headers);
    writer.write_all(&headers).await?;
    if no_body {
        return Ok(());
    }
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        if let Some(data) = frame.data_ref().filter(|data| !data.is_empty()) {
            if chunked {
                writer
                    .write_all(format!("{:x}\r\n", data.len()).as_bytes())
                    .await?;
            }
            writer.write_all(data).await?;
            if chunked {
                writer.write_all(b"\r\n").await?;
            }
        } else if let Some(trailers) = frame.trailers_ref().filter(|_| chunked) {
            let mut end = b"0\r\n".to_vec();
            append_headers(&mut end, trailers);
            writer.write_all(&end).await?;
            return Ok(());
        }
    }
    if chunked {
        writer.write_all(b"0\r\n\r\n").await?;
    }
    Ok(())
}

fn append_headers(output: &mut Vec<u8>, headers: &HeaderMap) {
    for (name, value) in headers {
        output.extend_from_slice(name.as_str().as_bytes());
        output.extend_from_slice(b": ");
        output.extend_from_slice(value.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
    output.extend_from_slice(b"\r\n");
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
