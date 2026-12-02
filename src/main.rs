use clap::{Parser, Subcommand};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

// Use the library module
use fls::fls;

/// Parse target argument in the format "partition:filename"
fn parse_target_mapping(s: &str) -> Result<(String, String), String> {
    match s.split_once(':') {
        Some((partition, filename)) => {
            if partition.is_empty() {
                Err("Partition name cannot be empty".to_string())
            } else if filename.is_empty() {
                Err("Filename cannot be empty".to_string())
            } else {
                Ok((partition.to_string(), filename.to_string()))
            }
        }
        None => Err("Format should be 'partition:filename' (e.g., 'boot_a:aboot.img')".to_string()),
    }
}

#[derive(Parser)]
#[command(name = "fls", version)]
#[command(about = "A small Rust utility for flashing devices")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Flash a block device from a URL, OCI image, or local file
    #[command(name = "from", visible_alias = "from-url")]
    From {
        /// Image source: http://, https://, oci://, file://, or a local path
        source: String,
        /// Destination device path or SSH target ([user@]host:/dev/emmc0)
        device: String,
        /// Path to CA certificate PEM file for TLS validation
        #[arg(long)]
        cacert: Option<PathBuf>,
        /// Ignore SSL certificate verification
        #[arg(short = 'k', long = "insecure-tls")]
        insecure_tls: bool,
        /// Buffer size in MB for input buffering (default: 128 MB)
        #[arg(long, default_value = "128")]
        buffer_size: usize,
        /// Write buffer size in MB; also limits remote unacknowledged DATA (default: 128 MB)
        #[arg(long, default_value = "128")]
        write_buffer_size: usize,
        /// Maximum number of retry attempts for failed downloads (default: 10)
        #[arg(long, default_value = "10")]
        max_retries: usize,
        /// Delay in seconds between retry attempts (default: 2)
        #[arg(long, default_value = "2")]
        retry_delay: u64,
        /// Enable debug output (prints all dd messages)
        #[arg(long)]
        debug: bool,
        /// Enable O_DIRECT mode for direct I/O (bypasses OS cache)
        #[arg(long)]
        o_direct: bool,
        /// Custom HTTP headers (can be used multiple times, format: 'Header: value')
        #[arg(short = 'H', long = "header")]
        headers: Vec<String>,
        /// Progress update interval in seconds (default: 0.5, accepts float values like 1.0 or 0.5)
        #[arg(short = 'i', long, default_value = "0.5")]
        progress_interval: f64,
        /// Print progress on new lines instead of clearing and rewriting the same line
        #[arg(short = 'n', long)]
        newline_progress: bool,
        /// Show memory statistics in progress display
        #[arg(long)]
        show_memory: bool,
        /// XZ decompression memory limit in MB (exceeds = single-thread fallback, then error)
        #[arg(long, default_value = "256")]
        xz_memlimit: u64,
        /// SSH password file (uses sshpass -f)
        #[arg(long, env = "FLS_SSH_PASS_FILE")]
        ssh_password_file: Option<String>,
        /// Enable SSH compression
        #[arg(long)]
        ssh_compress: bool,
        /// Require verified SSH host keys (default: skip host-key checks)
        #[arg(long)]
        strict_ssh_host_key_checking: bool,
        /// Write-head binary to upload (default: embedded aarch64-qnx7)
        #[arg(long, env = "FLS_WH_BIN")]
        wh_bin: Option<String>,
        /// Registry username for OCI authentication
        #[arg(short = 'u', long, env = "FLS_REGISTRY_USERNAME")]
        username: Option<String>,
        /// Registry password for OCI authentication (or use FLS_REGISTRY_PASSWORD env)
        #[arg(short = 'p', long, env = "FLS_REGISTRY_PASSWORD")]
        password: Option<String>,
        /// Glob pattern to match disk image file inside OCI layer tar (e.g., "*.img.xz")
        #[arg(long)]
        file_pattern: Option<String>,
    },
    /// Flash an OCI image to fastboot partitions via USB
    Fastboot {
        /// OCI image reference to download and flash (must be prefixed with "oci://")
        image_ref: String,
        /// Device serial number (optional, will use first device if not specified)
        #[arg(short = 's', long)]
        serial: Option<String>,
        /// Target partition and file override (e.g., "boot_a:boot_a.simg"), can be used multiple times
        #[arg(short = 't', long = "target", value_parser = parse_target_mapping)]
        targets: Vec<(String, String)>,
        /// Fastboot operation timeout in seconds (default: 1200)
        #[arg(long, default_value = "1200")]
        timeout: u32,
        /// Path to CA certificate PEM file for TLS validation
        #[arg(long)]
        cacert: Option<PathBuf>,
        /// Ignore SSL certificate verification
        #[arg(short = 'k', long = "insecure-tls")]
        insecure_tls: bool,
        /// Enable debug output
        #[arg(long)]
        debug: bool,
        /// Registry username for OCI authentication
        #[arg(short = 'u', long, env = "FLS_REGISTRY_USERNAME")]
        username: Option<String>,
        /// Registry password for OCI authentication (or use FLS_REGISTRY_PASSWORD env)
        #[arg(short = 'p', long, env = "FLS_REGISTRY_PASSWORD")]
        password: Option<String>,
    },
    /// Extract an OCI image's partitions into a directory, one file per partition
    ///
    /// Each layer whose annotation names a partition is downloaded, decompressed and written to
    /// <OUTPUT_DIR>/<partition>.img; when the manifest lists default partitions, only those are
    /// extracted. The partition-to-file map is written to <OUTPUT_DIR>/partitions.json, for
    /// callers that place the files themselves (for example a virtual machine's disk images).
    Extract {
        /// OCI image reference (must be prefixed with "oci://")
        image_ref: String,
        /// Directory to write the partition files and partitions.json into (created if missing)
        output_dir: PathBuf,
        /// Partition and layer title override (e.g., "boot_a:boot_a.simg"), can be used multiple times
        #[arg(short = 't', long = "target", value_parser = parse_target_mapping)]
        targets: Vec<(String, String)>,
        /// Path to CA certificate PEM file for TLS validation
        #[arg(long)]
        cacert: Option<PathBuf>,
        /// Ignore SSL certificate verification
        #[arg(short = 'k', long = "insecure-tls")]
        insecure_tls: bool,
        /// Maximum number of retry attempts for failed downloads (default: 10)
        #[arg(long, default_value = "10")]
        max_retries: usize,
        /// Delay in seconds between retry attempts (default: 2)
        #[arg(long, default_value = "2")]
        retry_delay: u64,
        /// Enable debug output
        #[arg(long)]
        debug: bool,
        /// Registry username for OCI authentication
        #[arg(short = 'u', long, env = "FLS_REGISTRY_USERNAME")]
        username: Option<String>,
        /// Registry password for OCI authentication (or use FLS_REGISTRY_PASSWORD env)
        #[arg(short = 'p', long, env = "FLS_REGISTRY_PASSWORD")]
        password: Option<String>,
    },
}

/// The index `fls extract` writes, mapping each partition to its file name in the output directory.
const PARTITIONS_INDEX: &str = "partitions.json";

/// A directory removed, with whatever is left in it, when dropped.
struct StagingDir(PathBuf);

impl StagingDir {
    fn create(parent: &Path) -> Result<Self, String> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = parent.join(format!(".extract-{}-{}", std::process::id(), nanos));
        std::fs::create_dir(&path)
            .map_err(|e| format!("cannot create {}: {}", path.display(), e))?;
        Ok(Self(path))
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Extract an image's partitions into `output_dir`, all or nothing.
///
/// Partitions are downloaded into a staging directory inside `output_dir` and moved into place
/// only once every one has been written, so a failed run never leaves a half-written file under a
/// final name. A stale index is removed first and the new one written last (through a temporary
/// file), so `partitions.json` only ever describes a completed run. File names in the index are
/// relative to the directory it is in, so it stays valid wherever that directory is read from.
async fn run_extract(
    reference: &str,
    options: &fls::OciOptions,
    output_dir: &Path,
    targets: &[(String, String)],
) -> Result<BTreeMap<String, String>, String> {
    let index_path = output_dir.join(PARTITIONS_INDEX);
    match std::fs::remove_file(&index_path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("cannot remove {}: {}", index_path.display(), e)),
    }

    let staging = StagingDir::create(output_dir)?;
    let extracted = match fls::oci::extract_files_by_annotations_with_overrides_to_dir(
        reference, options, &staging.0, targets,
    )
    .await
    {
        Ok(Some(partitions)) => partitions,
        // Only with -t targets on an image without partition annotations whose layer titles
        // they do not name. Unlike `fastboot`, `extract` has no file-pattern fallback.
        Ok(None) => {
            return Err(
                "the image has no partition annotations, and no -t target names one of \
                        its layer titles (extract does not search inside layer archives)"
                    .to_string(),
            )
        }
        Err(e) => return Err(e.to_string()),
    };

    let mut index = BTreeMap::new();
    let mut placed: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut partitions: Vec<_> = extracted.into_iter().collect();
    partitions.sort();
    for (partition, staged) in partitions {
        let name = format!("{}.img", partition);
        let destination = output_dir.join(&name);
        // Two -t targets may name the same layer; each partition still gets a file of its own.
        if let Some(first) = placed.get(&staged) {
            std::fs::copy(first, &destination)
                .map_err(|e| format!("cannot copy to {}: {}", destination.display(), e))?;
        } else {
            std::fs::rename(&staged, &destination)
                .map_err(|e| format!("cannot move into {}: {}", destination.display(), e))?;
            placed.insert(staged, destination);
        }
        index.insert(partition, name);
    }

    let json = serde_json::to_vec_pretty(&index).map_err(|e| e.to_string())?;
    let tmp = output_dir.join(format!(".{}.tmp", PARTITIONS_INDEX));
    std::fs::write(&tmp, json).map_err(|e| format!("cannot write {}: {}", tmp.display(), e))?;
    std::fs::rename(&tmp, &index_path)
        .map_err(|e| format!("cannot write {}: {}", index_path.display(), e))?;
    Ok(index)
}

#[tokio::main]
async fn main() {
    // Clap canonicalizes aliases, so detect the deprecated spelling from the
    // raw arguments before parsing.
    let deprecated_from_url = std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg.to_str() == Some("from-url"));
    let cli = Cli::parse();
    if deprecated_from_url {
        eprintln!("Warning: 'from-url' is deprecated; use 'from' instead.");
    }

    match cli.command {
        Commands::From {
            source,
            device,
            cacert,
            insecure_tls,
            buffer_size,
            write_buffer_size,
            max_retries,
            retry_delay,
            debug,
            o_direct,
            headers,
            progress_interval,
            newline_progress,
            show_memory,
            username,
            password,
            file_pattern,
            xz_memlimit,
            ssh_password_file,
            ssh_compress,
            strict_ssh_host_key_checking,
            wh_bin,
        } => {
            // Detect source scheme to determine handler
            let is_oci = source.starts_with("oci://");

            if debug {
                eprintln!("[DEBUG] Source: '{}', is_oci: {}", source, is_oci);
            }

            if is_oci {
                // OCI image - strip scheme prefix
                let image_ref = source
                    .strip_prefix("oci://")
                    .expect("Source should start with 'oci://' as verified above");

                println!("OCI flash command:");
                println!("  Image: {}", image_ref);
                println!("  Device: {}", device);
                match (&username, &password) {
                    (Some(_), None) | (None, Some(_)) => {
                        eprintln!(
                            "Error: OCI authentication requires both --username and --password"
                        );
                        std::process::exit(1);
                    }
                    (Some(_), Some(_)) => println!("  Auth: Using provided credentials"),
                    (None, None) => println!("  Auth: Anonymous"),
                }
                if let Some(ref pattern) = file_pattern {
                    println!("  File pattern: {}", pattern);
                }
                if let Some(ref cert_path) = cacert {
                    println!("  CA Certificate: {}", cert_path.display());
                }
                println!("  Ignore certificates: {}", insecure_tls);
                println!("  Buffer size: {} MB", buffer_size);
                println!("  Write buffer size: {} MB", write_buffer_size);
                println!("  Debug: {}", debug);
                println!("  O_DIRECT mode: {}", o_direct);
                println!();

                let options = fls::OciOptions {
                    common: fls::FlashOptions {
                        insecure_tls,
                        cacert,
                        device: device.clone(),
                        buffer_size_mb: buffer_size,
                        write_buffer_size_mb: write_buffer_size,
                        debug,
                        o_direct,
                        progress_interval_secs: progress_interval,
                        newline_progress,
                        show_memory,
                        xz_memlimit_mb: xz_memlimit,
                        ssh_password_file,
                        ssh_compress,
                        strict_ssh_host_key_checking,
                        wh_bin,
                    },
                    username,
                    password,
                    file_pattern,
                    max_retries,
                    retry_delay_secs: retry_delay,
                    annotation_schemas: vec![],
                };

                match fls::flash_from_oci(image_ref, options).await {
                    Ok(_) => {
                        println!("Result: FLASH_COMPLETED");
                        std::process::exit(0);
                    }
                    Err(e) => {
                        eprintln!("Error: {}", e);
                        println!("Result: FLASH_FAILED");
                        std::process::exit(1);
                    }
                }
            } else {
                // HTTP/HTTPS URL or local file
                let is_http = source.split_once("://").is_some_and(|(scheme, _)| {
                    scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
                });
                println!("Block flash command:");
                println!("  Source: {}", source);
                println!("  Device: {}", device);
                if is_http {
                    if let Some(ref cert_path) = cacert {
                        println!("  CA Certificate: {}", cert_path.display());
                    }
                    println!("  Ignore certificates: {}", insecure_tls);
                    println!("  Max retries: {}", max_retries);
                    println!("  Retry delay: {} seconds", retry_delay);
                }
                println!("  Buffer size: {} MB", buffer_size);
                println!("  Write buffer size: {} MB", write_buffer_size);
                println!("  Debug: {}", debug);
                println!("  O_DIRECT mode: {}", o_direct);

                // Parse headers in the format "Header: value"
                let parsed_headers: Vec<(String, String)> = headers
                    .iter()
                    .filter_map(|h| {
                        let Some((name, value)) = h.split_once(':') else {
                            eprintln!("Warning: Ignoring invalid header format: {}", h);
                            return None;
                        };
                        let name = name.trim().to_string();
                        let value = value.trim().to_string();

                        if name.is_empty() {
                            eprintln!("Warning: Ignoring header with empty name: {}", h);
                            return None;
                        }
                        if value.is_empty() {
                            eprintln!("Warning: Header '{}' has empty value", name);
                        }
                        Some((name, value))
                    })
                    .collect();

                if !parsed_headers.is_empty() && is_http {
                    println!("  Custom headers:");
                    for (name, value) in &parsed_headers {
                        println!("    {}: {}", name, value);
                    }
                }
                println!();

                let options = fls::BlockFlashOptions {
                    common: fls::FlashOptions {
                        insecure_tls,
                        cacert,
                        device: device.clone(),
                        buffer_size_mb: buffer_size,
                        write_buffer_size_mb: write_buffer_size,
                        debug,
                        o_direct,
                        progress_interval_secs: progress_interval,
                        newline_progress,
                        show_memory,
                        xz_memlimit_mb: xz_memlimit,
                        ssh_password_file,
                        ssh_compress,
                        strict_ssh_host_key_checking,
                        wh_bin,
                    },
                    max_retries,
                    retry_delay_secs: retry_delay,
                    headers: parsed_headers,
                };

                match fls::flash_from(&source, options).await {
                    Ok(_) => {
                        println!("Result: FLASH_COMPLETED");
                        std::process::exit(0);
                    }
                    Err(e) => {
                        eprintln!("Error: {}", e);
                        println!("Result: FLASH_FAILED");
                        std::process::exit(1);
                    }
                }
            }
        }
        Commands::Fastboot {
            image_ref,
            serial,
            targets,
            timeout,
            cacert,
            insecure_tls,
            debug,
            username,
            password,
        } => {
            let image_ref_input = image_ref;
            let image_ref = match image_ref_input.strip_prefix("oci://") {
                Some(reference) => reference,
                None => {
                    eprintln!(
                        "Error: fastboot expects an OCI image reference prefixed with 'oci://'"
                    );
                    eprintln!("  Example: fls fastboot oci://quay.io/org/image:latest");
                    std::process::exit(1);
                }
            };

            println!("Fastboot flash command:");
            println!("  Image: {}", image_ref_input);
            if let Some(ref serial) = serial {
                println!("  Device serial: {}", serial);
            }
            if !targets.is_empty() {
                println!("  Target partitions:");
                for (partition, filename) in &targets {
                    println!("    {} → {}", partition, filename);
                }
            }
            if let Some(ref cert_path) = cacert {
                println!("  CA Certificate: {}", cert_path.display());
            }
            println!("  Ignore certificates: {}", insecure_tls);
            println!("  Timeout: {} seconds", timeout);
            println!("  Debug: {}", debug);
            match (&username, &password) {
                (Some(_), None) | (None, Some(_)) => {
                    eprintln!("Error: OCI authentication requires both --username and --password");
                    std::process::exit(1);
                }
                (Some(_), Some(_)) => println!("  Auth: Using provided credentials"),
                (None, None) => println!("  Auth: Anonymous"),
            }
            println!();

            let options = fls::FastbootOptions {
                http: fls::HttpClientOptions {
                    insecure_tls,
                    cacert,
                    debug,
                },
                device_serial: serial,
                partition_mappings: targets,
                timeout_secs: timeout,
                username,
                password,
            };

            match fls::flash_from_fastboot(image_ref, options).await {
                Ok(_) => {
                    println!("Result: FLASH_COMPLETED");
                    std::process::exit(0);
                }
                Err(e) => {
                    eprintln!("Error: {}", e);
                    println!("Result: FLASH_FAILED");
                    std::process::exit(1);
                }
            }
        }
        Commands::Extract {
            image_ref,
            output_dir,
            targets,
            cacert,
            insecure_tls,
            max_retries,
            retry_delay,
            debug,
            username,
            password,
        } => {
            let Some(reference) = image_ref.strip_prefix("oci://") else {
                eprintln!("Error: extract expects an OCI image reference prefixed with 'oci://'");
                eprintln!("  Example: fls extract oci://quay.io/org/image:latest ./partitions");
                std::process::exit(1);
            };
            if username.is_some() != password.is_some() {
                eprintln!("Error: OCI authentication requires both --username and --password");
                std::process::exit(1);
            }
            if let Err(e) = std::fs::create_dir_all(&output_dir) {
                eprintln!("Error: cannot create {}: {}", output_dir.display(), e);
                std::process::exit(1);
            }

            let options = fls::OciOptions {
                common: fls::FlashOptions {
                    insecure_tls,
                    cacert,
                    debug,
                    ..fls::FlashOptions::default()
                },
                username,
                password,
                file_pattern: None,
                max_retries,
                retry_delay_secs: retry_delay,
                annotation_schemas: vec![],
            };

            match run_extract(reference, &options, &output_dir, &targets).await {
                Ok(index) => {
                    for (partition, file) in &index {
                        println!("  {} -> {}", partition, file);
                    }
                    println!("Result: EXTRACT_COMPLETED");
                }
                Err(e) => {
                    eprintln!("Error: {}", e);
                    println!("Result: EXTRACT_FAILED");
                    std::process::exit(1);
                }
            }
        }
    }
}
