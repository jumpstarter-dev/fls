//! `fls extract`: an OCI image's partitions, one file per partition, plus partitions.json.

mod common;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

const REPO: &str = "test/machine";
const TAG: &str = "latest";
const PARTITION: &str = "automotive.sdv.cloud.redhat.com/partition";
const DEFAULT_PARTITIONS: &str = "automotive.sdv.cloud.redhat.com/default-partitions";
const TITLE: &str = "org.opencontainers.image.title";

/// An HTTPS registry serving one manifest and any number of blobs, by path.
async fn spawn_registry(
    routes: HashMap<String, Vec<u8>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let cert_dir = PathBuf::from("tests/test_certs");
    let cert = fs::read_to_string(cert_dir.join("server-cert.pem")).unwrap();
    let key = fs::read_to_string(cert_dir.join("server-key.pem")).unwrap();
    let certs = rustls_pemfile::certs(&mut cert.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = rustls_pemfile::private_key(&mut key.as_bytes())
        .unwrap()
        .unwrap();
    let mut config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let routes = Arc::new(routes);

    let handle = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let routes = routes.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(stream).await else {
                    return;
                };
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let routes = routes.clone();
                    async move {
                        let path = req.uri().path();
                        let response = if path == "/v2/" {
                            Response::new(Full::new(Bytes::new()))
                        } else if let Some(body) = routes.get(path) {
                            let mut response =
                                Response::new(Full::new(Bytes::copy_from_slice(body)));
                            if path.contains("/manifests/") {
                                response.headers_mut().insert(
                                    "Content-Type",
                                    "application/vnd.oci.image.manifest.v1+json"
                                        .parse()
                                        .unwrap(),
                                );
                            }
                            response
                        } else {
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .unwrap()
                        };
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    (address, handle)
}

struct Layer {
    digest: &'static str,
    media_type: &'static str,
    annotations: serde_json::Value,
    body: Vec<u8>,
}

/// Serve a manifest of `layers` (with `annotations` on the manifest) and every layer's blob.
async fn serve(
    layers: Vec<Layer>,
    annotations: serde_json::Value,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let manifest = serde_json::json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.empty.v1+json", "digest": "sha256:config", "size": 2},
        "annotations": annotations,
        "layers": layers.iter().map(|l| serde_json::json!({
            "mediaType": l.media_type,
            "digest": l.digest,
            "size": l.body.len(),
            "annotations": l.annotations,
        })).collect::<Vec<_>>(),
    });
    let mut routes = HashMap::new();
    routes.insert(
        format!("/v2/{REPO}/manifests/{TAG}"),
        manifest.to_string().into_bytes(),
    );
    for layer in layers {
        routes.insert(format!("/v2/{REPO}/blobs/{}", layer.digest), layer.body);
    }
    spawn_registry(routes).await
}

/// A disk, a kernel and a device tree, the shape of a direct-kernel-boot virtual machine.
fn machine_layers(disk: &[u8], kernel: &[u8]) -> Vec<Layer> {
    vec![
        Layer {
            digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            media_type: "application/vnd.automotive.disk.v1+gzip",
            annotations: serde_json::json!({PARTITION: "root", TITLE: "disk.img.gz"}),
            body: common::compress_gz(disk),
        },
        Layer {
            digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            media_type: "application/vnd.automotive.kernel.v1",
            annotations: serde_json::json!({PARTITION: "kernel", TITLE: "Image"}),
            body: kernel.to_vec(),
        },
        Layer {
            digest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            media_type: "application/octet-stream",
            annotations: serde_json::json!({PARTITION: "dtb", TITLE: "board.dtb"}),
            body: b"dtb".to_vec(),
        },
    ]
}

async fn extract(address: SocketAddr, out: &Path, extra: &[&str]) -> std::process::Output {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_fls"));
    command
        .args(["extract", &format!("oci://{address}/{REPO}:{TAG}")])
        .arg(out)
        .args([
            "--cacert",
            "tests/test_certs/ca-cert.pem",
            "--max-retries",
            "0",
        ])
        .args(extra)
        .kill_on_drop(true);
    tokio::time::timeout(std::time::Duration::from_secs(20), command.output())
        .await
        .unwrap()
        .unwrap()
}

/// partitions.json, with each file name resolved against the directory it is in.
fn index(out: &Path) -> BTreeMap<String, PathBuf> {
    let names: BTreeMap<String, String> =
        serde_json::from_slice(&fs::read(out.join("partitions.json")).unwrap()).unwrap();
    for name in names.values() {
        assert!(
            !Path::new(name).is_absolute() && !name.contains('/'),
            "{name} is relative to the index"
        );
    }
    names
        .into_iter()
        .map(|(p, name)| (p, out.join(name)))
        .collect()
}

/// Nothing but the partition files and the index: no staging directory, no temporary index.
fn assert_only(out: &Path, expected: &[&str]) {
    let mut names: Vec<String> = fs::read_dir(out)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, expected);
}

#[tokio::test]
async fn extracts_every_annotated_partition_decompressed() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let disk = common::create_test_data(256 * 1024);
    let (address, server) = serve(machine_layers(&disk, b"kernel"), serde_json::json!({})).await;
    let dir = tempdir().unwrap();
    let out = dir.path().join("out");

    let output = extract(address, &out, &[]).await;

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(stdout.lines().last(), Some("Result: EXTRACT_COMPLETED"));
    let map = index(&out);
    assert_eq!(map.keys().collect::<Vec<_>>(), ["dtb", "kernel", "root"]);
    assert_eq!(
        fs::read(&map["root"]).unwrap(),
        disk,
        "the gzip layer is written decompressed"
    );
    assert_eq!(fs::read(&map["kernel"]).unwrap(), b"kernel");
    assert_eq!(fs::read(&map["dtb"]).unwrap(), b"dtb");
    assert_only(
        &out,
        &["dtb.img", "kernel.img", "partitions.json", "root.img"],
    );
    server.abort();
}

#[tokio::test]
async fn default_partitions_limit_what_is_extracted() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (address, server) = serve(
        machine_layers(b"disk", b"kernel"),
        serde_json::json!({DEFAULT_PARTITIONS: "root,kernel"}),
    )
    .await;
    let dir = tempdir().unwrap();

    let output = extract(address, dir.path(), &[]).await;

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        index(dir.path()).keys().collect::<Vec<_>>(),
        ["kernel", "root"]
    );
    server.abort();
}

#[tokio::test]
async fn a_target_maps_a_layer_title_to_a_partition() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (address, server) = serve(machine_layers(b"disk", b"kernel"), serde_json::json!({})).await;
    let dir = tempdir().unwrap();

    // kernel_b names the layer that is already the kernel partition: both get a file of their own.
    let output = extract(address, dir.path(), &["-t", "kernel_b:Image"]).await;

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let map = index(dir.path());
    assert_eq!(fs::read(&map["kernel_b"]).unwrap(), b"kernel");
    assert_eq!(fs::read(&map["kernel"]).unwrap(), b"kernel");
    assert_ne!(map["kernel"], map["kernel_b"]);
    assert!(map.contains_key("root"));
    server.abort();
}

#[tokio::test]
async fn a_failed_run_removes_a_stale_index_and_leaves_no_staging() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let layers = vec![Layer {
        digest: "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
        media_type: "application/octet-stream",
        annotations: serde_json::json!({PARTITION: "root", TITLE: "disk.img"}),
        body: b"disk".to_vec(),
    }];
    let (address, server) = serve(layers, serde_json::json!({})).await;
    let dir = tempdir().unwrap();
    // What an earlier, successful run left behind.
    fs::write(
        dir.path().join("partitions.json"),
        br#"{"root": "root.img"}"#,
    )
    .unwrap();
    fs::write(dir.path().join("root.img"), b"old disk").unwrap();

    // root extracts, then the target naming a layer the image does not have fails the run.
    let output = extract(address, dir.path(), &["-t", "kernel:missing-title"]).await;

    assert!(!output.status.success());
    assert!(
        !dir.path().join("partitions.json").exists(),
        "a stale index must not survive a failed run"
    );
    assert_eq!(
        fs::read(dir.path().join("root.img")).unwrap(),
        b"old disk",
        "nothing was moved into place"
    );
    assert_only(dir.path(), &["root.img"]);
    server.abort();
}

#[tokio::test]
async fn a_relative_output_dir_gives_an_index_that_resolves_anywhere() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (address, server) = serve(machine_layers(b"disk", b"kernel"), serde_json::json!({})).await;
    let dir = tempdir().unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_fls"))
        .current_dir(dir.path())
        .args(["extract", &format!("oci://{address}/{REPO}:{TAG}"), "out"])
        .arg("--cacert")
        .arg(fs::canonicalize("tests/test_certs/ca-cert.pem").unwrap())
        .args(["--max-retries", "0"])
        .output()
        .await
        .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Read from a different working directory than the one fls ran in.
    let map = index(&dir.path().join("out"));
    assert_eq!(fs::read(&map["kernel"]).unwrap(), b"kernel");
    server.abort();
}

#[tokio::test]
async fn an_image_without_partitions_fails_and_writes_no_index() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let layers = vec![Layer {
        digest: "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
        media_type: "application/octet-stream",
        annotations: serde_json::json!({}),
        body: b"x".to_vec(),
    }];
    let (address, server) = serve(layers, serde_json::json!({})).await;
    let dir = tempdir().unwrap();

    let output = extract(address, dir.path(), &[]).await;

    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).lines().last(),
        Some("Result: EXTRACT_FAILED")
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("No partitions found"));
    assert!(!dir.path().join("partitions.json").exists());
    server.abort();
}

#[tokio::test]
async fn rejects_a_reference_without_the_oci_scheme() {
    let dir = tempdir().unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_fls"))
        .args(["extract", "quay.io/org/image:latest"])
        .arg(dir.path())
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("prefixed with 'oci://'"));
}
