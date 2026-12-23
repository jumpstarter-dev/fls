use crate::fls::download_error::DownloadError;
use crate::fls::options::HttpClientOptions;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::{future, stream, StreamExt};
use reqwest::header::{HeaderValue, CONTENT_RANGE, ETAG, LAST_MODIFIED, RANGE};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::time::Duration;
use tokio::sync::mpsc;

/// Bytes asked for per range request. Up to `connections` segments are held in
/// memory while an earlier one is still arriving.
const SEGMENT_SIZE: u64 = 8 * 1024 * 1024;

pub(crate) type InputStream = BoxStream<'static, Result<Bytes, DownloadError>>;

pub(crate) async fn setup_http_client(
    options: &HttpClientOptions,
) -> Result<Client, Box<dyn std::error::Error>> {
    if options.debug {
        eprintln!("\n[DEBUG] Initializing HTTP Client:");
        eprintln!("[DEBUG]   TLS Backend: rustls");
        eprintln!("[DEBUG]   Protocol: HTTP/1.1");
        eprintln!("[DEBUG]   Connection Pool: max 10 idle per host");
        eprintln!("[DEBUG]   Pool Idle Timeout: 90s");
        eprintln!("[DEBUG]   TCP Keepalive: 10s");
        eprintln!("[DEBUG]   TCP Nodelay: enabled");
        eprintln!("[DEBUG]   Request Timeout: 7200s (2 hours)");
        eprintln!("[DEBUG]   Connect Timeout: 30s");
        eprintln!("[DEBUG]   DNS Resolver: system resolver");
    }

    let mut builder = Client::builder()
        // Explicitly use rustls TLS backend for better custom CA support
        .use_rustls_tls()
        // HTTP/2 would multiplex parallel segments over a single TCP connection.
        .http1_only()
        // Increase connection pool settings
        .pool_max_idle_per_host(10)
        .pool_idle_timeout(Some(Duration::from_secs(90)))
        // Enable TCP keepalive to prevent connection drops
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .tcp_nodelay(true) // Disable Nagle's algorithm for lower latency
        // Very long timeout for large downloads
        .timeout(Duration::from_secs(2 * 3600))
        .connect_timeout(Duration::from_secs(30))
        // Use system DNS resolver for better performance
        .no_hickory_dns();

    // Add custom CA certificate if provided
    if let Some(ca_cert_path) = &options.cacert {
        println!("Loading CA certificate from: {}", ca_cert_path.display());
        if options.debug {
            eprintln!(
                "[DEBUG]   Custom CA Certificate: {}",
                ca_cert_path.display()
            );
        }
        let cert_bytes = std::fs::read(ca_cert_path)
            .map_err(|e| format!("Failed to read CA certificate file: {}", e))?;

        let cert = reqwest::Certificate::from_pem(&cert_bytes)
            .map_err(|e| format!("Failed to parse CA certificate: {}", e))?;

        builder = builder.add_root_certificate(cert);
        println!("CA certificate loaded successfully");
    }

    if options.insecure_tls {
        println!("Warning: Certificate verification is disabled");
        if options.debug {
            eprintln!("[DEBUG]   Certificate Verification: DISABLED (insecure)");
        }
        builder = builder.danger_accept_invalid_certs(true);
    }

    if options.debug {
        eprintln!("[DEBUG] HTTP Client initialized successfully\n");
    }

    Ok(builder.build()?)
}

/// An opened download, delivered in file order from the requested offset.
pub(crate) struct Download {
    pub(crate) stream: InputStream,
    pub(crate) file: FileId,
}

/// Identifies the file being downloaded. Responses that disagree must not be
/// combined, neither across segments nor across a resume.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FileId {
    /// Size of the whole file, if the server reported it.
    pub(crate) total: Option<u64>,
    etag: Option<HeaderValue>,
    last_modified: Option<HeaderValue>,
}

impl FileId {
    fn of(response: &Response, total: Option<u64>) -> Self {
        Self {
            total,
            etag: response.headers().get(ETAG).cloned(),
            last_modified: response.headers().get(LAST_MODIFIED).cloned(),
        }
    }

    fn check(&self, received: &FileId) -> Result<(), DownloadError> {
        if self != received {
            return Err(DownloadError::SourceChanged(format!(
                "expected {self:?}, got {received:?}"
            )));
        }
        Ok(())
    }
}

/// Download `url` from byte `start` to its end over up to `connections`
/// parallel range requests.
///
/// A server that ignores `Range` sends the whole file on one connection; the
/// first `start` bytes are then dropped. After an error the stream must be
/// dropped; the caller resumes by opening the download again with the `file` it
/// has been receiving.
pub(crate) async fn open_download(
    url: &str,
    client: &Client,
    start: u64,
    file: Option<&FileId>,
    custom_headers: &[(String, String)],
    connections: NonZeroUsize,
    debug: bool,
) -> Result<Download, DownloadError> {
    if start > 0 {
        println!("Resuming download from: {} (byte offset: {})", url, start);
    } else {
        println!("Starting download from: {}", url);
    }

    let mut request = client
        .get(url)
        .header("User-Agent", "fls/0.1.0")
        .header("Accept", "*/*")
        .header("Accept-Encoding", "identity"); // Don't compress, we're handling .xz ourselves
    for (name, value) in custom_headers {
        request = request.header(name, value);
    }

    if debug {
        eprintln!("\n[DEBUG] HTTP Request: GET {} from byte {}", url, start);
        for (name, value) in custom_headers {
            eprintln!("[DEBUG]   {}: {}", name, value);
        }
    }

    let asked = start..start + SEGMENT_SIZE;
    let response = request_range(&request, &asked).await?;

    if debug {
        eprintln!(
            "\n[DEBUG] HTTP Response: {:?} {}",
            response.version(),
            response.status()
        );
        for (name, value) in response.headers() {
            eprintln!("[DEBUG]   {}: {:?}", name, value);
        }
        if let Some(remote_addr) = response.remote_addr() {
            eprintln!("[DEBUG]   Remote Address: {}", remote_addr);
        }
        eprintln!();
    }

    let download = if response.status() == StatusCode::PARTIAL_CONTENT {
        let (range, total) = content_range(&response)?;
        if range.start != start || range.end > asked.end {
            return Err(DownloadError::Other(format!(
                "Server returned bytes {range:?} instead of {asked:?}"
            )));
        }
        let file = FileId::of(&response, Some(total));
        Download {
            stream: segments(request, response, range, total, file.clone(), connections),
            file,
        }
    } else {
        if start > 0 {
            println!("Warning: Server does not support range requests, skipping received data");
        }
        Download {
            file: FileId::of(&response, response.content_length()),
            stream: skip_bytes(response, start),
        }
    };
    if let Some(file) = file {
        file.check(&download.file)?;
    }
    if let Some(total) = download.file.total {
        println!("Content length: {} bytes", total);
    }
    Ok(download)
}

async fn request_range(
    request: &RequestBuilder,
    range: &Range<u64>,
) -> Result<Response, DownloadError> {
    let response = request
        .try_clone()
        .expect("a GET request without a body can be cloned")
        .header(RANGE, format!("bytes={}-{}", range.start, range.end - 1))
        .send()
        .await
        .map_err(DownloadError::from_reqwest)?;
    if !response.status().is_success() {
        return Err(DownloadError::from_http_response(&response));
    }
    Ok(response)
}

/// The bytes a 206 response covers, and the size of the whole file.
fn content_range(response: &Response) -> Result<(Range<u64>, u64), DownloadError> {
    let value = response.headers().get(CONTENT_RANGE);
    value
        .and_then(|value| parse_content_range(value.to_str().ok()?))
        .ok_or_else(|| DownloadError::Other(format!("Unusable Content-Range: {value:?}")))
}

/// Parse `bytes <first>-<last>/<total>` into a half-open range and the total.
fn parse_content_range(value: &str) -> Option<(Range<u64>, u64)> {
    let (range, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let (first, last): (u64, u64) = (first.parse().ok()?, last.parse().ok()?);
    let total = total.parse().ok()?;
    (first <= last && last < total).then(|| (first..last + 1, total))
}

/// Stream a file from `range`, whose response is already open, to its end.
fn segments(
    request: RequestBuilder,
    first: Response,
    range: Range<u64>,
    total: u64,
    file: FileId,
    connections: NonZeroUsize,
) -> InputStream {
    // The server may grant less than SEGMENT_SIZE; keep to what it grants.
    let step = range.end - range.start;
    let ranges = (range.start..total)
        .step_by(step as usize)
        .map(move |start| start..(start + step).min(total));
    let mut first = Some(first);
    // `buffered` starts a segment when it enters the window and yields them in
    // file order.
    stream::iter(ranges)
        .map(move |range| {
            let request = request
                .try_clone()
                .expect("a GET request without a body can be cloned");
            future::ready(spawn_segment(request, first.take(), range, file.clone()))
        })
        .buffered(connections.get())
        .flatten()
        .boxed()
}

/// Receive one segment in its own task, so its connection stays busy while the
/// consumer is still on an earlier segment. The channel needs no bound of its
/// own: it never holds more than the segment.
fn spawn_segment(
    request: RequestBuilder,
    opened: Option<Response>,
    range: Range<u64>,
    file: FileId,
) -> InputStream {
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        // The channel closes when the download is abandoned, which must also
        // end a segment whose connection has stalled.
        let result = tokio::select! {
            result = receive_segment(&request, opened, &range, &file, &tx) => result,
            _ = tx.closed() => return,
        };
        if let Err(e) = result {
            let _ = tx.send(Err(e));
        }
    });
    stream::poll_fn(move |cx| rx.poll_recv(cx)).boxed()
}

async fn receive_segment(
    request: &RequestBuilder,
    opened: Option<Response>,
    range: &Range<u64>,
    file: &FileId,
    tx: &mpsc::UnboundedSender<Result<Bytes, DownloadError>>,
) -> Result<(), DownloadError> {
    let response = match opened {
        Some(response) => response,
        None => request_range(request, range).await?,
    };
    let (received, total) = content_range(&response)?;
    file.check(&FileId::of(&response, Some(total)))?;
    if received != *range {
        return Err(DownloadError::Other(format!(
            "Server returned bytes {received:?} instead of {range:?}"
        )));
    }
    let mut position = range.start;
    let mut body = response.bytes_stream();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(DownloadError::from_reqwest)?;
        position += chunk.len() as u64;
        if position > range.end {
            break;
        }
        // Fails only once the channel is closed, which ends this task.
        let _ = tx.send(Ok(chunk));
    }
    if position != range.end {
        return Err(DownloadError::ConnectionError(format!(
            "bytes {range:?} ended at {position}"
        )));
    }
    Ok(())
}

/// Stream a whole-file response without its first `skip` bytes. Skipped chunks
/// are passed on empty, so the consumer's read timeout sees them arrive.
fn skip_bytes(response: Response, skip: u64) -> InputStream {
    let body = response.bytes_stream().boxed();
    stream::try_unfold((body, skip), |(mut body, skip)| async move {
        match body.next().await {
            Some(chunk) => {
                let mut chunk = chunk.map_err(DownloadError::from_reqwest)?;
                let skipped = skip.min(chunk.len() as u64);
                let rest = chunk.split_off(skipped as usize);
                Ok(Some((rest, (body, skip - skipped))))
            }
            None if skip > 0 => Err(DownloadError::ConnectionError(format!(
                "the file ended {skip} bytes before the resume point"
            ))),
            None => Ok(None),
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::parse_content_range;

    #[test]
    fn content_range_is_parsed_or_rejected() {
        assert_eq!(
            parse_content_range("bytes 0-1023/4096"),
            Some((0..1024, 4096))
        );
        assert_eq!(
            parse_content_range("bytes 4095-4095/4096"),
            Some((4095..4096, 4096))
        );
        for unusable in [
            "bytes 0-1023/*",
            "bytes */4096",
            "bytes 9-3/4096",
            "bytes 0-4096/4096",
            "items 0-1/2",
        ] {
            assert_eq!(parse_content_range(unusable), None, "{unusable}");
        }
    }
}
