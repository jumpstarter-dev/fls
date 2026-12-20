use std::io::{self, BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{mpsc as std_mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use super::block_writer::WriterCommand;
use super::options::FlashOptions;
use super::remote_mounts::{
    guard_devices, parse_linux_probe, parse_qnx_mounts, probe_command, reboot_session_command,
    refusal_message, remount_ro_command, Probe, RemoteMount, TargetOs, REBOOTING, REBOOT_FAILED,
    REBOOT_READY,
};

const MAGIC: [u8; 4] = *b"FLSW";
const PROTO_VER: u8 = 1;
const OP_DATA: u8 = 0x01;
const OP_SEEK: u8 = 0x03;
const OP_SYNC: u8 = 0x04;
const OP_QUIT: u8 = 0x05;
const OP_ZERO: u8 = 0x09;
const OP_SIZE: u8 = 0x0a;
const R_READY: u8 = 0x81;
const R_ACK: u8 = 0x82;
const R_PROG: u8 = 0x83;
const R_ERR: u8 = 0x84;
const R_DONE: u8 = 0x85;
const R_SIZE: u8 = 0x89;
const CHUNK_SIZE: usize = 8 << 20;
// Write heads embedded at build time (see build.rs). An artifact that was
// not built is an empty placeholder; select_embedded_wh() rejects it.
const EMBEDDED_WHS: &[(&str, &[u8])] = &[
    (
        "flswh-aarch64-qnx7",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-aarch64-qnx7")),
    ),
    (
        "flswh-aarch64-linux",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-aarch64-linux")),
    ),
    (
        "flswh-arm-linux",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-arm-linux")),
    ),
    (
        "flswh-x86_64-linux",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-x86_64-linux")),
    ),
    (
        "flswh-aarch64-darwin",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-aarch64-darwin")),
    ),
    (
        "flswh-x86_64-darwin",
        include_bytes!(concat!(env!("OUT_DIR"), "/flswh-x86_64-darwin")),
    ),
];
const REMOTE_WH: &str = "/tmp/fls-wh";

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn encode_frame(op: u8, payload: &[u8]) -> io::Result<Vec<u8>> {
    let length = u32::try_from(payload.len()).map_err(|_| invalid("Frame payload too large"))?;
    let mut frame = Vec::with_capacity(9 + payload.len());
    frame.extend_from_slice(&MAGIC);
    frame.push(op);
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

fn encode_data_frame(data: &[u8]) -> io::Result<Vec<u8>> {
    if data.len() > CHUNK_SIZE {
        return Err(invalid("DATA chunk exceeds 8 MiB"));
    }
    let mut payload = Vec::with_capacity(data.len() + 8);
    payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
    payload.extend_from_slice(data);
    payload.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
    encode_frame(OP_DATA, &payload)
}

struct FrameReader<R: Read> {
    reader: BufReader<R>,
}

impl<R: Read> FrameReader<R> {
    fn new(reader: R) -> Self {
        Self {
            reader: BufReader::new(reader),
        }
    }

    fn read_frame(&mut self) -> io::Result<(u8, Vec<u8>)> {
        let mut magic = [0; 4];
        self.reader.read_exact(&mut magic)?;
        while magic != MAGIC {
            magic.copy_within(1.., 0);
            self.reader.read_exact(&mut magic[3..])?;
        }
        let mut header = [0; 5];
        self.reader.read_exact(&mut header)?;
        let length = u32::from_le_bytes(header[1..].try_into().unwrap()) as usize;
        // READ responses are capped at 1 MiB; all other records are smaller.
        if length > 1 << 20 {
            return Err(invalid("Remote response exceeds 1 MiB"));
        }
        let mut payload = vec![0; length];
        self.reader.read_exact(&mut payload)?;
        Ok((header[0], payload))
    }
}

/// Parsed SSH destination.
#[derive(Debug)]
pub(crate) struct SshTarget {
    pub host: String,
    pub port: Option<u16>,
    pub device: String,
}

/// Parse `ssh://[user@]host[:port]/device` (with IPv6 bracket support) or
/// the legacy `[user@]host:/device` form.  Returns `Ok(None)` for local
/// paths, `Err` for malformed `ssh://` URIs that can never be local paths.
pub(crate) fn parse_ssh_target(device: &str) -> io::Result<Option<SshTarget>> {
    if device.starts_with('/') {
        return Ok(None);
    }
    if let Some(rest) = device.strip_prefix("ssh://") {
        let bad =
            |msg: &str| {
                io::Error::new(io::ErrorKind::InvalidInput,
            format!("malformed SSH destination: {msg} — expected ssh://[user@]host[:port]/device"))
            };
        let slash = rest.find('/').ok_or_else(|| bad("missing /device path"))?;
        let authority = &rest[..slash];
        let device_path = &rest[slash..];
        if authority.is_empty() {
            return Err(bad("empty host"));
        }
        if device_path.len() < 2 {
            return Err(bad("missing device path after /"));
        }
        // Find the host:port boundary, respecting IPv6 brackets.
        let port_start = match authority.rfind(']') {
            Some(i) => i + 1,
            None => authority.find('@').map_or(0, |i| i + 1),
        };
        let (host_part, port) = match authority[port_start..].find(':') {
            Some(i) => {
                let port_str = &authority[port_start + i + 1..];
                let p = port_str
                    .parse::<u16>()
                    .map_err(|_| bad(&format!("invalid port \"{port_str}\"")))?;
                (&authority[..port_start + i], Some(p))
            }
            None => (authority, None),
        };
        let host = host_part.replace(['[', ']'], "");
        if host.is_empty() {
            return Err(bad("empty host"));
        }
        return Ok(Some(SshTarget {
            host,
            port,
            device: device_path.to_owned(),
        }));
    }
    // Legacy: [user@]host:/device
    match device.split_once(':') {
        Some((host, path)) if !host.is_empty() && path.starts_with('/') => Ok(Some(SshTarget {
            host: host.to_owned(),
            port: None,
            device: path.to_owned(),
        })),
        _ => Ok(None),
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn ssh_command(
    host: &str,
    remote_command: &str,
    port: Option<u16>,
    options: &FlashOptions,
) -> Command {
    let mut command = if let Some(file) = &options.ssh_password_file {
        let mut command = Command::new("sshpass");
        command.args(["-f", file, "ssh"]);
        command
    } else if std::env::var_os("SSHPASS").is_some() {
        let mut command = Command::new("sshpass");
        command.args(["-e", "ssh"]);
        command
    } else {
        Command::new("ssh")
    };
    if options.ssh_compress {
        command.arg("-C");
    }
    if let Some(port) = port {
        command.arg("-p").arg(port.to_string());
    }
    // Streaming stdin belongs to the protocol; terminal prompts would stall it.
    if options.strict_ssh_host_key_checking {
        command.args(["-o", "StrictHostKeyChecking=yes"]);
    } else {
        command.args([
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "UserKnownHostsFile=/dev/null",
            "-o",
            "LogLevel=ERROR",
        ]);
    }
    if command.get_program() == "ssh" {
        command.args(["-o", "BatchMode=yes"]);
    }
    command.args(["-T", "--", host, remote_command]);
    command
}

fn detect_target(
    host: &str,
    port: Option<u16>,
    options: &FlashOptions,
) -> io::Result<(String, String, String)> {
    let command = "PATH=/proc/boot:/usr/bin:/bin:$PATH; \
        os=$(uname -s) || exit; echo \"$os\"; \
        if [ \"$os\" = QNX ]; then uname -p; else uname -m; fi || exit; uname -r";
    let output = ssh_command(host, command, port, options)
        .stdin(Stdio::null())
        .output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason = if stderr.trim().is_empty() {
            "remote platform probe failed without diagnostic output"
        } else {
            stderr.trim()
        };
        let port_flag = port.map(|p| format!(" -p {p}")).unwrap_or_default();
        return Err(io::Error::other(format!(
            "SSH to {host} failed ({}): {reason}\nCheck the connection with `ssh{port_flag} {}`",
            output.status,
            shell_quote(host)
        )));
    }
    let text = std::str::from_utf8(&output.stdout)
        .map_err(|_| invalid("Remote platform response is not UTF-8"))?;
    let fields: Vec<_> = text.lines().map(str::trim).collect();
    if fields.len() != 3 || fields.iter().any(|field| field.is_empty()) {
        return Err(invalid(
            "Expected remote OS, processor architecture, and release",
        ));
    }
    Ok((fields[0].into(), fields[1].into(), fields[2].into()))
}

/// Map a remote `uname` triple (os, arch, release) to an embedded write
/// head artifact name. Pure function; see EMBEDDED_WHS for the artifacts.
fn wh_name_for(os: &str, arch: &str, release: &str) -> Option<&'static str> {
    match os {
        "QNX"
            if matches!(arch, "aarch64" | "aarch64le" | "arm64")
                && release.split('.').next() == Some("7") =>
        {
            Some("flswh-aarch64-qnx7")
        }
        "Linux" => match arch {
            "aarch64" | "aarch64_be" | "arm64" => Some("flswh-aarch64-linux"),
            "arm" | "armhf" | "armv7l" | "armv6l" => Some("flswh-arm-linux"),
            "x86_64" | "amd64" => Some("flswh-x86_64-linux"),
            _ => None,
        },
        "Darwin" => match arch {
            "aarch64" | "arm64" => Some("flswh-aarch64-darwin"),
            "x86_64" => Some("flswh-x86_64-darwin"),
            _ => None,
        },
        _ => None,
    }
}

/// Select the embedded write head for a remote platform. Errors (rather
/// than guessing) when the platform is unknown or its artifact was not
/// embedded at build time.
fn select_embedded_wh(os: &str, arch: &str, release: &str) -> io::Result<&'static [u8]> {
    let name = wh_name_for(os, arch, release).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "No embedded write head for {os} {arch} {release}. \
                 Pass --wh-bin built for this target"
            ),
        )
    })?;
    let (_, binary) = EMBEDDED_WHS
        .iter()
        .find(|(n, _)| *n == name)
        .expect("wh_name_for and EMBEDDED_WHS must agree");
    if binary.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "{name} was not embedded. Build the write heads \
                 (`make remote-wh` for QNX, `make linux` for Linux) or pass --wh-bin"
            ),
        ));
    }
    Ok(binary)
}

fn upload_wh(
    host: &str,
    binary: &[u8],
    port: Option<u16>,
    options: &FlashOptions,
) -> io::Result<()> {
    // QNX boot-image utilities may be absent from the default PATH.
    let remote_command =
        format!("PATH=/proc/boot:/usr/bin:/bin:$PATH; cat > {REMOTE_WH} && chmod +x {REMOTE_WH}");
    // ponytail: one upload path per host; use unique paths for concurrent flash sessions.
    let mut child = ssh_command(host, &remote_command, port, options)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()?;
    let result = child.stdin.take().unwrap().write_all(binary);
    if let Err(error) = result {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    let status = child.wait()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "Write-head upload failed: {status}"
        )));
    }
    Ok(())
}

fn run_remote(
    host: &str,
    command: &str,
    port: Option<u16>,
    options: &FlashOptions,
) -> io::Result<std::process::Output> {
    ssh_command(host, command, port, options)
        .stdin(Stdio::null())
        .output()
}

fn probe_mounts(
    host: &str,
    port: Option<u16>,
    options: &FlashOptions,
    os: TargetOs,
    device: &str,
) -> io::Result<Probe> {
    let output = run_remote(
        host,
        &probe_command(os, &shell_quote(device)),
        port,
        options,
    )?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "Listing mounts on the target failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    Ok(match os {
        TargetOs::Linux => parse_linux_probe(&text, REMOTE_WH),
        TargetOs::Qnx => parse_qnx_mounts(&text, device),
    })
}

/// Linux: the partitions the write head must mark read-only (`--ro`) so the
/// running kernel can't write its cached view of the old filesystems over the
/// new image (e.g. ext4 recording an error in the superblock). Mounts that
/// can't be guarded only get a warning.
fn read_only_guards(kind: TargetOs, mounts: &[RemoteMount]) -> Vec<String> {
    if kind != TargetOs::Linux {
        return Vec::new();
    }
    let (guards, unguarded) = guard_devices(mounts);
    for mount in unguarded {
        eprintln!(
            "Warning: {} on {} can't be protected from write-back during the flash",
            mount.source, mount.mountpoint
        );
    }
    guards
}

/// Make sure no filesystem on the target device can write while (or after)
/// it is overwritten: refuse, remount read-only (--remount-ro), or warn
/// (--force). Returns the partitions the write head should mark read-only.
fn prepare_target_mounts(
    host: &str,
    port: Option<u16>,
    options: &FlashOptions,
    os: &str,
    device: &str,
) -> io::Result<Vec<String>> {
    let Some(kind) = TargetOs::from_uname(os) else {
        if options.remount_ro || options.reboot {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("--remount-ro and --reboot are not supported on {os} targets"),
            ));
        }
        if options.debug {
            eprintln!("[DEBUG] Mounted-filesystem check not supported on {os}; skipped");
        }
        return Ok(Vec::new());
    };
    let probe = probe_mounts(host, port, options, kind, device)?;
    if !probe.resolved {
        eprintln!(
            "Warning: could not resolve {device} on the target; skipping the mounted-filesystem check"
        );
        return Ok(Vec::new());
    }
    if probe.upload_dir_on_device {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{REMOTE_WH} is on {device}, the device being flashed; the write head \
                 must run from another filesystem (e.g. a tmpfs /tmp)"
            ),
        ));
    }
    if options.debug {
        for mount in &probe.mounts {
            eprintln!(
                "[DEBUG] Target filesystem: {} on {} (read-only: {:?})",
                mount.source, mount.mountpoint, mount.read_only
            );
        }
    }
    let writable: Vec<&RemoteMount> = probe
        .mounts
        .iter()
        .filter(|mount| mount.may_be_writable())
        .collect();
    if writable.is_empty() {
        return Ok(read_only_guards(kind, &probe.mounts));
    }
    if !options.remount_ro {
        if options.force {
            eprintln!(
                "Warning: flashing {device} while filesystems on it may be writable (--force):"
            );
            for mount in &writable {
                eprintln!("  {} on {}", mount.source, mount.mountpoint);
            }
            // No --ro guards: they would make the writable filesystems fail.
            return Ok(Vec::new());
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            refusal_message(device, &writable),
        ));
    }
    let command = remount_ro_command(kind, &probe.mounts, shell_quote);
    if options.debug {
        eprintln!("[DEBUG] Remount: {command}");
    }
    let output = run_remote(host, &command, port, options)?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "Remounting read-only failed: {}\nA process probably has a file open for \
             writing on it; stop it (e.g. syslogd) and retry.",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    // Linux reports the result; QNX doesn't, so its exit status is trusted.
    let mut guards = Vec::new();
    if kind == TargetOs::Linux {
        let after = probe_mounts(host, port, options, kind, device)?;
        let still: Vec<&RemoteMount> = after
            .mounts
            .iter()
            .filter(|mount| mount.may_be_writable())
            .collect();
        if !still.is_empty() {
            return Err(io::Error::other(format!(
                "Still writable after remount: {}",
                still
                    .iter()
                    .map(|m| m.mountpoint.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        guards = read_only_guards(kind, &after.mounts);
    }
    for mount in &writable {
        eprintln!(
            "Remounted read-only: {} ({})",
            mount.mountpoint, mount.source
        );
    }
    Ok(guards)
}

/// SSH session opened before the flash that reboots the target on request.
/// Dropping it without `trigger` closes stdin, so the target doesn't reboot.
struct RebootSession {
    child: Child,
    input: Option<ChildStdin>,
    lines: std_mpsc::Receiver<String>,
}

impl RebootSession {
    fn open(
        host: &str,
        port: Option<u16>,
        options: &FlashOptions,
        os: TargetOs,
    ) -> io::Result<Self> {
        let mut child = ssh_command(host, &reboot_session_command(os), port, options)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let input = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = std_mpsc::channel();
        std::thread::Builder::new()
            .name("fls-ssh-reboot".into())
            .spawn(move || {
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    if tx.send(line).is_err() {
                        break;
                    }
                }
            })?;
        let session = Self {
            child,
            input,
            lines,
        };
        match session.lines.recv_timeout(Duration::from_secs(60)) {
            Ok(line) if line.trim() == REBOOT_READY => Ok(session),
            Ok(line) => Err(io::Error::other(format!(
                "Unexpected output from the reboot session: {line}"
            ))),
            Err(_) => Err(io::Error::other(
                "Could not open the reboot control session over SSH",
            )),
        }
    }

    fn trigger(mut self) -> io::Result<()> {
        let mut input = self
            .input
            .take()
            .ok_or_else(|| io::Error::other("Reboot session already closed"))?;
        input.write_all(b"reboot\n")?;
        drop(input);
        let mut confirmed = false;
        // After the confirmation, keep listening briefly for a failure report;
        // the connection normally just drops as the target goes down.
        let mut deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(remaining) {
                Ok(line) if line.starts_with(REBOOT_FAILED) => {
                    return Err(io::Error::other(format!(
                        "Reboot command failed on the target ({line})"
                    )));
                }
                Ok(line) if line.trim() == REBOOTING => {
                    confirmed = true;
                    deadline = Instant::now() + Duration::from_secs(10);
                }
                Ok(_) => {}
                Err(_) if confirmed => return Ok(()),
                Err(_) => {
                    return Err(io::Error::other("The target did not confirm the reboot"));
                }
            }
        }
    }
}

impl Drop for RebootSession {
    fn drop(&mut self) {
        self.input.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_response<R: Read>(output: &mut FrameReader<R>) -> io::Result<(u8, Vec<u8>)> {
    let (op, payload) = output.read_frame()?;
    if op == R_ERR {
        if payload.len() != 14 {
            return Err(invalid("Malformed remote ERR"));
        }
        let code = payload[0];
        let command = payload[1];
        let errno = u32::from_le_bytes(payload[2..6].try_into().unwrap());
        let offset = u64::from_le_bytes(payload[6..].try_into().unwrap());
        let reason = match code {
            0 => "device I/O error",
            1 => "CRC mismatch",
            2 => "unsupported or malformed command",
            _ => "unknown error",
        };
        return Err(io::Error::other(format!(
            "Remote {reason}: opcode {command:#04x}, errno {errno}, offset {offset}"
        )));
    }
    Ok((op, payload))
}

struct Expected {
    op: u8,
    start: u64,
    bytes: u64,
    charge: usize,
}

#[derive(Default)]
struct FlowState {
    bytes: usize,
    commands: usize,
    error: Option<io::Error>,
}

struct FlowControl {
    state: Mutex<FlowState>,
    ready: Condvar,
    limit: usize,
}

impl FlowControl {
    fn new(limit: usize) -> Self {
        Self {
            state: Mutex::new(FlowState::default()),
            ready: Condvar::new(),
            limit,
        }
    }

    fn reserve(&self, bytes: usize) -> io::Result<()> {
        if bytes > self.limit {
            return Err(invalid("Frame exceeds SSH in-flight window"));
        }
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(error) = &state.error {
                return Err(io::Error::new(error.kind(), error.to_string()));
            }
            // Also bound metadata for tiny ZERO/SEEK requests.
            if state.bytes <= self.limit - bytes && state.commands < 1024 {
                state.bytes += bytes;
                state.commands += 1;
                return Ok(());
            }
            state = self.ready.wait(state).unwrap();
        }
    }

    fn complete(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap();
        state.bytes -= bytes;
        state.commands -= 1;
        self.ready.notify_all();
    }

    fn fail(&self, error: &io::Error) {
        let mut state = self.state.lock().unwrap();
        if state.error.is_none() {
            state.error = Some(io::Error::new(error.kind(), error.to_string()));
        }
        self.ready.notify_all();
    }

    fn wait_idle(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(error) = &state.error {
                return Err(io::Error::new(error.kind(), error.to_string()));
            }
            if state.commands == 0 {
                return Ok(());
            }
            state = self.ready.wait(state).unwrap();
        }
    }
}

fn expect_ok<R: Read>(
    output: &mut FrameReader<R>,
    expected: &Expected,
    progress: &mpsc::UnboundedSender<u64>,
) -> io::Result<()> {
    let mut last_done = 0;
    loop {
        let (op, payload) = read_response(output)?;
        if op == R_PROG && matches!(expected.op, OP_DATA | OP_ZERO) && payload.len() == 16 {
            let offset = u64::from_le_bytes(payload[..8].try_into().unwrap());
            let done = u64::from_le_bytes(payload[8..].try_into().unwrap());
            if done < last_done
                || done > expected.bytes
                || expected.start.checked_add(done) != Some(offset)
            {
                return Err(invalid("Invalid remote PROG range"));
            }
            last_done = done;
            let _ = progress.send(offset);
        } else if op == R_ACK && payload.len() == 17 && payload[0] == expected.op {
            let offset = u64::from_le_bytes(payload[1..9].try_into().unwrap());
            let written = u64::from_le_bytes(payload[9..].try_into().unwrap());
            if offset != expected.start || written != expected.bytes {
                return Err(invalid("Remote OK does not match the command range"));
            }
            if matches!(expected.op, OP_DATA | OP_ZERO | OP_SEEK) {
                let _ = progress.send(expected.start + expected.bytes);
            }
            return Ok(());
        } else {
            return Err(invalid(format!(
                "Unexpected response {op:#04x} to {:#04x}",
                expected.op
            )));
        }
    }
}

fn read_acks(
    mut output: FrameReader<ChildStdout>,
    requests: std_mpsc::Receiver<Expected>,
    flow: Arc<FlowControl>,
    child: Arc<Mutex<Child>>,
    progress: mpsc::UnboundedSender<u64>,
) -> io::Result<u64> {
    let result = (|| {
        let mut total = 0u64;
        while let Ok(expected) = requests.recv() {
            if expected.op == OP_QUIT {
                let (op, payload) = read_response(&mut output)?;
                if op != R_DONE || payload.len() != 8 {
                    return Err(invalid("Invalid write-head DONE"));
                }
                if u64::from_le_bytes(payload[..].try_into().unwrap()) != total {
                    return Err(invalid("DONE total does not match acknowledged writes"));
                }
                flow.complete(expected.charge);
                return Ok(total);
            }
            expect_ok(&mut output, &expected, &progress)?;
            if matches!(expected.op, OP_DATA | OP_ZERO) {
                total = total
                    .checked_add(expected.bytes)
                    .ok_or_else(|| invalid("Written byte count overflow"))?;
            }
            flow.complete(expected.charge);
        }
        Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "SSH writer closed without QUIT",
        ))
    })();
    if let Err(ref error) = result {
        flow.fail(error);
        // Interrupt a sender blocked in write_all when the peer reports an error.
        let _ = child.lock().unwrap().kill();
    }
    result
}

struct Session {
    child: Arc<Mutex<Child>>,
    input: Option<ChildStdin>,
    requests: Option<std_mpsc::Sender<Expected>>,
    reader: Option<std::thread::JoinHandle<io::Result<u64>>>,
    flow: Arc<FlowControl>,
    cursor: u64,
    size: u64,
    pending: Vec<u8>,
    frame_size: usize,
}

impl Session {
    fn new(
        mut child: Child,
        progress: mpsc::UnboundedSender<u64>,
        window: usize,
    ) -> io::Result<Self> {
        let input = child.stdin.take().unwrap();
        let mut output = FrameReader::new(child.stdout.take().unwrap());
        let (tx, rx) = std_mpsc::channel();
        let mut session = Self {
            child: Arc::new(Mutex::new(child)),
            input: Some(input),
            requests: Some(tx),
            reader: None,
            flow: Arc::new(FlowControl::new(window)),
            cursor: 0,
            size: 0,
            pending: Vec::with_capacity(window.min(CHUNK_SIZE)),
            frame_size: window.min(CHUNK_SIZE),
        };
        let (op, payload) = read_response(&mut output)?;
        if op != R_READY || payload.len() != 9 || payload[0] != PROTO_VER {
            return Err(invalid(
                "Invalid write-head READY or unsupported protocol version",
            ));
        }
        let advertised = u64::from_le_bytes(payload[1..].try_into().unwrap());
        // SIZE distinguishes an unknown startup size from a genuinely empty device.
        session
            .input
            .as_mut()
            .unwrap()
            .write_all(&encode_frame(OP_SIZE, &[])?)?;
        let (op, payload) = read_response(&mut output)?;
        if op != R_SIZE || payload.len() != 8 {
            return Err(invalid("Invalid write-head SIZE response"));
        }
        session.size = u64::from_le_bytes(payload[..].try_into().unwrap());
        if advertised != session.size {
            return Err(invalid("READY and SIZE disagree about device capacity"));
        }
        let flow = Arc::clone(&session.flow);
        let child = Arc::clone(&session.child);
        session.reader = Some(
            std::thread::Builder::new()
                .name("fls-ssh-acks".into())
                .spawn(move || read_acks(output, rx, flow, child, progress))?,
        );
        Ok(session)
    }

    fn queue_frame(&mut self, op: u8, start: u64, bytes: u64, frame: &[u8]) -> io::Result<()> {
        let charge = if op == OP_DATA { bytes as usize } else { 1 };
        self.flow.reserve(charge)?;
        if self
            .requests
            .as_ref()
            .unwrap()
            .send(Expected {
                op,
                start,
                bytes,
                charge,
            })
            .is_err()
        {
            return Err(self.reader_error());
        }
        self.input
            .as_mut()
            .unwrap()
            .write_all(frame)
            .map_err(|_| self.reader_error())
    }

    /// Join the reader thread and return its error.  The reader always has
    /// the real cause (the remote ERR frame); the sender only sees a
    /// secondary broken-pipe symptom.
    fn reader_error(&mut self) -> io::Error {
        self.input.take();
        self.requests.take();
        if let Some(handle) = self.reader.take() {
            if let Ok(Err(e)) = handle.join() {
                return e;
            }
        }
        io::Error::new(io::ErrorKind::BrokenPipe, "SSH connection closed")
    }

    fn send(&mut self, op: u8, start: u64, bytes: u64, payload: &[u8]) -> io::Result<()> {
        self.queue_frame(op, start, bytes, &encode_frame(op, payload)?)
    }

    fn check_range(&self, bytes: u64) -> io::Result<()> {
        if self.cursor > self.size || bytes > self.size - self.cursor {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Write at {} of {bytes} bytes exceeds remote device size {}",
                    self.cursor, self.size
                ),
            ));
        }
        Ok(())
    }

    fn write(&mut self, data: &[u8]) -> io::Result<()> {
        self.check_range(data.len() as u64)?;
        let mut remaining = data;
        while !remaining.is_empty() {
            let n = remaining.len().min(self.frame_size - self.pending.len());
            self.pending.extend_from_slice(&remaining[..n]);
            self.cursor += n as u64;
            remaining = &remaining[n..];
            if self.pending.len() == self.frame_size {
                self.flush_pending()?;
            }
        }
        Ok(())
    }

    fn flush_pending(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let bytes = self.pending.len() as u64;
        let start = self.cursor - bytes;
        self.queue_frame(OP_DATA, start, bytes, &encode_data_frame(&self.pending)?)?;
        self.pending.clear();
        Ok(())
    }

    fn seek(&mut self, offset: u64) -> io::Result<()> {
        if offset > self.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Seek exceeds remote device size",
            ));
        }
        self.flush_pending()?;
        self.send(OP_SEEK, offset, 0, &offset.to_le_bytes())?;
        self.cursor = offset;
        Ok(())
    }

    fn fill(&mut self, pattern: [u8; 4], bytes: u64) -> io::Result<()> {
        self.check_range(bytes)?;
        self.flush_pending()?;
        if pattern == [0; 4] {
            self.send(OP_ZERO, self.cursor, bytes, &bytes.to_le_bytes())?;
            self.cursor += bytes;
        } else {
            // ponytail: nonzero fills travel as DATA; add FILL if bandwidth matters.
            let mut buffer = vec![0; CHUNK_SIZE];
            buffer.as_chunks_mut::<4>().0.fill(pattern);
            let mut remaining = bytes;
            while remaining > 0 {
                let n = remaining.min(CHUNK_SIZE as u64) as usize;
                self.write(&buffer[..n])?;
                remaining -= n as u64;
            }
        }
        Ok(())
    }

    /// Flush, SYNC and QUIT. With `reboot` the write head was started with
    /// `--reboot`: it reboots once it has sent DONE and stdin is closed, so
    /// stdin stays open until DONE has been read.
    fn finish(mut self, reboot: bool) -> io::Result<u64> {
        self.flush_pending()?;
        self.flow.wait_idle()?;
        self.send(OP_SYNC, self.cursor, 0, &[])?;
        self.send(OP_QUIT, self.cursor, 0, &[])?;
        self.requests.take();
        if !reboot {
            self.input.take();
        }
        self.reader
            .take()
            .unwrap()
            .join()
            .map_err(|_| io::Error::other("SSH response reader panicked"))??;
        self.input.take();
        if reboot {
            // The flash itself succeeded (DONE validated); only report the reboot.
            match self.await_reboot() {
                Ok(()) => eprintln!("Target is rebooting"),
                Err(error) => eprintln!(
                    "Warning: flash completed, but {error}. Power-cycle the target; \
                     do not remount its filesystems read-write."
                ),
            }
            return Ok(self.cursor);
        }
        let status = self.child.lock().unwrap().wait()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "Remote writer exited with {status}"
            )));
        }
        // Match the local writer: completion includes sparse seeks/skips.
        // The ACK reader separately validates DONE's physical write count.
        Ok(self.cursor)
    }
}

impl Session {
    /// After DONE: the write head is rebooting the target. A rebooting host
    /// rarely closes the SSH connection cleanly, so don't wait long. Exit
    /// code 1 means the reboot call failed on the target.
    fn await_reboot(&mut self) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut child = self.child.lock().unwrap();
        loop {
            match child.try_wait()? {
                Some(status) if status.code() == Some(1) => {
                    return Err(io::Error::other(
                        "the write head could not reboot the target",
                    ))
                }
                Some(status) if status.success() => {
                    return Err(io::Error::other("the write head did not reboot the target"))
                }
                Some(_) => return Ok(()), // connection dropped as the target went down
                None if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Ok(());
                }
                None => std::thread::sleep(Duration::from_millis(100)),
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.input.take();
        self.requests.take();
        // std::process::Child does not reap or terminate on drop.
        let _ = self.child.lock().unwrap().kill();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        let _ = self.child.lock().unwrap().wait();
    }
}

pub(crate) struct SshBlockWriter {
    writer_tx: mpsc::Sender<WriterCommand>,
    writer_handle: tokio::task::JoinHandle<io::Result<u64>>,
    writer_error: Arc<Mutex<Option<io::Error>>>,
}

impl SshBlockWriter {
    pub(crate) fn new(
        host: String,
        port: Option<u16>,
        device: String,
        progress: mpsc::UnboundedSender<u64>,
        options: &FlashOptions,
    ) -> io::Result<Self> {
        if host.is_empty()
            || host.starts_with('-')
            || host.contains('\0')
            || device.is_empty()
            || !device.starts_with('/')
            || device.contains('\0')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Expected ssh://[user@]host[:port]/device or [user@]host:/device",
            ));
        }
        if port == Some(0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SSH port must be between 1 and 65535",
            ));
        }
        let window = options
            .write_buffer_size_mb
            .max(1)
            .checked_mul(1 << 20)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSH write buffer size overflow",
                )
            })?;
        // A --wh-bin write head is resolved up front; the embedded one is
        // selected for the remote platform after target detection below.
        let explicit_wh = match &options.wh_bin {
            Some(path) => Some(std::fs::read(path)?),
            None => None,
        };
        let options = options.clone();
        let (writer_tx, mut writer_rx) = mpsc::channel((options.write_buffer_size_mb / 8).max(1));
        let writer_error = Arc::new(Mutex::new(None));
        let error_state = Arc::clone(&writer_error);
        let writer_handle = tokio::task::spawn_blocking(move || {
            let result = (|| {
                let (os, arch, release) = detect_target(&host, port, &options)?;
                let binary = match explicit_wh {
                    Some(binary) => binary,
                    None => select_embedded_wh(&os, &arch, &release)?.to_vec(),
                };
                if binary.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "Write head binary is empty",
                    ));
                }
                if options.debug {
                    eprintln!("[DEBUG] Remote platform: {os} {arch} {release}");
                }
                let guards = prepare_target_mounts(&host, port, &options, &os, &device)?;
                // Linux: the write head reboots (it's already in RAM; a new
                // process would be loaded from the replaced filesystem).
                // QNX: a shell session opened before the flash runs
                // `shutdown` (from the boot image in RAM).
                let kind = TargetOs::from_uname(&os);
                let head_reboots = options.reboot && kind == Some(TargetOs::Linux);
                let reboot = match kind {
                    Some(TargetOs::Qnx) if options.reboot => {
                        Some(RebootSession::open(&host, port, &options, TargetOs::Qnx)?)
                    }
                    _ => None,
                };
                upload_wh(&host, &binary, port, &options)?;
                let mut remote_command = format!("{REMOTE_WH} {}", shell_quote(&device));
                for guard in &guards {
                    remote_command.push_str(&format!(" --ro {}", shell_quote(guard)));
                }
                if head_reboots {
                    remote_command.push_str(" --reboot");
                }
                if options.debug {
                    eprintln!("[DEBUG] Write head: {remote_command}");
                }
                let child = ssh_command(&host, &remote_command, port, &options)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::inherit())
                    .spawn()?;
                let mut session = Session::new(child, progress, window)?;
                if options.debug {
                    eprintln!("[DEBUG] Remote device size: {} bytes", session.size);
                    eprintln!("[DEBUG] SSH in-flight DATA window: {} MiB", window >> 20);
                }
                while let Some(command) = writer_rx.blocking_recv() {
                    match command {
                        WriterCommand::Write(data) => session.write(&data)?,
                        WriterCommand::Seek(offset) => session.seek(offset)?,
                        WriterCommand::Fill { pattern, bytes } => session.fill(pattern, bytes)?,
                    }
                }
                let written = session.finish(head_reboots)?;
                if let Some(reboot) = reboot {
                    match reboot.trigger() {
                        Ok(()) => eprintln!("Target is rebooting"),
                        Err(error) => eprintln!(
                            "Warning: flash completed, but the reboot failed: {error}. \
                             Power-cycle the target; do not remount its filesystems read-write."
                        ),
                    }
                }
                Ok(written)
            })();
            if let Err(ref error) = result {
                *error_state.lock().unwrap() =
                    Some(io::Error::new(error.kind(), error.to_string()));
            }
            result
        });
        Ok(Self {
            writer_tx,
            writer_handle,
            writer_error,
        })
    }

    pub(crate) async fn write(&self, data: Vec<u8>) -> io::Result<()> {
        self.send(WriterCommand::Write(data)).await
    }

    pub(crate) async fn seek(&self, offset: u64) -> io::Result<()> {
        self.send(WriterCommand::Seek(offset)).await
    }

    pub(crate) async fn fill(&self, pattern: [u8; 4], bytes: u64) -> io::Result<()> {
        self.send(WriterCommand::Fill { pattern, bytes }).await
    }

    async fn send(&self, command: WriterCommand) -> io::Result<()> {
        self.writer_tx.send(command).await.map_err(|_| {
            match self.writer_error.lock().unwrap().as_ref() {
                Some(error) => io::Error::new(error.kind(), error.to_string()),
                None => io::Error::new(io::ErrorKind::BrokenPipe, "SSH writer channel closed"),
            }
        })
    }

    pub(crate) async fn close(self) -> io::Result<u64> {
        drop(self.writer_tx);
        self.writer_handle.await.map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Seek};
    use std::sync::OnceLock;

    #[test]
    fn wh_name_for_maps_remote_platforms() {
        // QNX 7 aarch64 (the original embedded target)
        assert_eq!(
            wh_name_for("QNX", "aarch64", "7.0"),
            Some("flswh-aarch64-qnx7")
        );
        assert_eq!(
            wh_name_for("QNX", "aarch64le", "7.1"),
            Some("flswh-aarch64-qnx7")
        );
        assert_eq!(wh_name_for("QNX", "x86_64", "7.0"), None);
        assert_eq!(
            wh_name_for("QNX", "aarch64", "7.1-beta"),
            Some("flswh-aarch64-qnx7")
        );
        // Linux
        assert_eq!(
            wh_name_for("Linux", "aarch64", "6.6.0"),
            Some("flswh-aarch64-linux")
        );
        assert_eq!(
            wh_name_for("Linux", "armv7l", "6.1.0"),
            Some("flswh-arm-linux")
        );
        assert_eq!(
            wh_name_for("Linux", "x86_64", "6.8.0"),
            Some("flswh-x86_64-linux")
        );
        assert_eq!(wh_name_for("Linux", "riscv64", "6.6.0"), None);
        // macOS (artifacts only exist when built natively on a mac host)
        assert_eq!(
            wh_name_for("Darwin", "aarch64", "24.0"),
            Some("flswh-aarch64-darwin")
        );
        assert_eq!(
            wh_name_for("Darwin", "x86_64", "23.0"),
            Some("flswh-x86_64-darwin")
        );
        // everything else: no embedded write head
        assert_eq!(wh_name_for("FreeBSD", "aarch64", "14.0"), None);
        assert_eq!(wh_name_for("Plan9", "amd64", "plan9"), None);
    }

    fn native_binary() -> &'static std::path::Path {
        static BUILD: OnceLock<tempfile::TempDir> = OnceLock::new();
        BUILD
            .get_or_init(|| {
                let dir = tempfile::tempdir().unwrap();
                let source =
                    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("remote/fls-wh.c");
                assert!(Command::new("cc")
                    .arg("-O2")
                    .arg(source)
                    .arg("-o")
                    .arg(dir.path().join("fls-wh"))
                    .status()
                    .unwrap()
                    .success());
                dir
            })
            .path()
    }

    fn native_child(device: &std::path::Path) -> Child {
        Command::new(native_binary().join("fls-wh"))
            .arg(device)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn native_session(device: &std::path::Path) -> Session {
        Session::new(
            native_child(device),
            mpsc::unbounded_channel().0,
            2 * CHUNK_SIZE,
        )
        .unwrap()
    }

    #[test]
    fn framing_crc_resync_and_bounds() {
        let encoded = encode_data_frame(b"123456789").unwrap();
        assert_eq!(&encoded[..13], b"FLSW\x01\x11\x00\x00\x00\x09\x00\x00\x00");
        assert_eq!(&encoded[encoded.len() - 4..], &0xcbf43926u32.to_le_bytes());
        let mut stream = b"junkFLSF".to_vec();
        stream.extend_from_slice(&encoded);
        let (op, payload) = FrameReader::new(Cursor::new(stream)).read_frame().unwrap();
        assert_eq!(op, OP_DATA);
        assert_eq!(payload.len(), 17);
        let mut truncated = encoded.clone();
        truncated.pop();
        assert_eq!(
            FrameReader::new(Cursor::new(truncated))
                .read_frame()
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        let mut oversized = b"FLSW\x86".to_vec();
        oversized.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            FrameReader::new(Cursor::new(oversized))
                .read_frame()
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn target_parsing_auth_and_shell_quoting() {
        fn t(input: &str) -> Option<(String, Option<u16>, String)> {
            parse_ssh_target(input)
                .unwrap()
                .map(|t| (t.host, t.port, t.device))
        }
        // Legacy form
        assert_eq!(
            t("root@board:/dev/emmc0"),
            Some(("root@board".into(), None, "/dev/emmc0".into()))
        );
        // ssh:// with port
        assert_eq!(
            t("ssh://root@board:2222/dev/emmc0"),
            Some(("root@board".into(), Some(2222), "/dev/emmc0".into()))
        );
        // ssh:// without port
        assert_eq!(
            t("ssh://board/dev/emmc0"),
            Some(("board".into(), None, "/dev/emmc0".into()))
        );
        // ssh:// IPv6 with port
        assert_eq!(
            t("ssh://root@[::1]:2222/dev/emmc0"),
            Some(("root@::1".into(), Some(2222), "/dev/emmc0".into()))
        );
        // ssh:// IPv6 without port
        assert_eq!(
            t("ssh://root@[::1]/dev/emmc0"),
            Some(("root@::1".into(), None, "/dev/emmc0".into()))
        );
        // Local paths and non-SSH strings → Ok(None)
        assert_eq!(t("/dev/disk:local"), None);
        assert_eq!(t("image.img"), None);
        // Malformed ssh:// URIs → Err (not silent None)
        for bad in [
            "ssh:///dev/foo",
            "ssh://board",
            "ssh://root@board:22a/dev/x",
            "ssh://root@::1/dev/x",
        ] {
            assert_eq!(
                parse_ssh_target(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{bad}"
            );
        }
        let options = FlashOptions {
            ssh_password_file: Some("password file".into()),
            ssh_compress: true,
            ..Default::default()
        };
        let command = ssh_command("board", "echo ready", Some(11223), &options);
        assert_eq!(command.get_program(), "sshpass");
        let args: Vec<_> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        assert_eq!(
            args,
            [
                "-f",
                "password file",
                "ssh",
                "-C",
                "-p",
                "11223",
                "-o",
                "StrictHostKeyChecking=no",
                "-o",
                "UserKnownHostsFile=/dev/null",
                "-o",
                "LogLevel=ERROR",
                "-T",
                "--",
                "board",
                "echo ready"
            ]
        );
        let path = "/dev/a'b; $(echo injected)";
        let output = Command::new("sh")
            .args(["-c", &format!("printf '%s' {}", shell_quote(path))])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, path.as_bytes());
        assert_eq!(
            wh_name_for("QNX", "aarch64le", "7.1.0"),
            Some("flswh-aarch64-qnx7")
        );
        for (os, arch, release) in [
            ("QNX", "x86_64", "7.1.0"),
            ("QNX", "aarch64le", "8.0.0"),
            ("Linux", "riscv64", "6.1.0"),
            ("FreeBSD", "aarch64", "14.0"),
        ] {
            assert_eq!(wh_name_for(os, arch, release), None);
        }
    }

    #[test]
    fn native_write_head_round_trip_and_capacity() {
        let mut device = tempfile::NamedTempFile::new().unwrap();
        device.write_all(&vec![0x55; CHUNK_SIZE * 3]).unwrap();
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
        let mut session =
            Session::new(native_child(device.path()), progress_tx, 2 * CHUNK_SIZE).unwrap();
        session.write(&vec![0xa5; CHUNK_SIZE + 17]).unwrap();
        session.seek(32).unwrap();
        session.fill([0; 4], (CHUNK_SIZE + 5) as u64).unwrap();
        session.seek(16).unwrap();
        session.fill([1, 2, 3, 4], 7).unwrap();
        assert_eq!(
            session.fill([0; 4], u64::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            session.seek(u64::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        session.seek(session.size - 1).unwrap();
        assert_eq!(
            session.write(&[1, 2]).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let final_offset = session.cursor;
        assert_eq!(session.finish(false).unwrap(), final_offset);
        assert_eq!(final_offset, (3 * CHUNK_SIZE - 1) as u64);
        let mut last_progress = None;
        while let Ok(offset) = progress_rx.try_recv() {
            last_progress = Some(offset);
        }
        assert_eq!(last_progress, Some(final_offset));
        device.seek(io::SeekFrom::Start(0)).unwrap();
        let mut prefix = [0; 32];
        device.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix[..16], &[0xa5; 16]);
        assert_eq!(&prefix[16..23], &[1, 2, 3, 4, 1, 2, 3]);
        let mut zeros = vec![1; CHUNK_SIZE + 5];
        device.read_exact(&mut zeros).unwrap();
        assert!(zeros.iter().all(|&byte| byte == 0));
        let mut tail = [0; 1];
        device.read_exact(&mut tail).unwrap();
        assert_eq!(tail, [0x55]);
    }

    #[test]
    fn small_writes_coalesce_and_flush_at_command_boundaries() {
        let mut device = tempfile::NamedTempFile::new().unwrap();
        device.as_file().set_len(16).unwrap();
        let mut session = native_session(device.path());
        session.write(b"ab").unwrap();
        session.write(b"cd").unwrap();
        assert_eq!(session.pending, b"abcd");
        let mut head = [0; 4];
        device.read_exact(&mut head).unwrap();
        assert_eq!(head, [0; 4]);
        session.seek(8).unwrap();
        session.flow.wait_idle().unwrap();
        assert!(session.pending.is_empty());
        device.seek(io::SeekFrom::Start(0)).unwrap();
        device.read_exact(&mut head).unwrap();
        assert_eq!(&head, b"abcd");
        session.write(b"ef").unwrap();
        session.fill([1, 2, 3, 4], 4).unwrap();
        session.write(b"gh").unwrap();
        assert_eq!(session.finish(false).unwrap(), 16);
        device.seek(io::SeekFrom::Start(8)).unwrap();
        let mut tail = [0; 8];
        device.read_exact(&mut tail).unwrap();
        assert_eq!(&tail, b"ef\x01\x02\x03\x04gh");
    }

    #[test]
    fn streams_two_frames_before_the_first_ack() {
        // The peer withholds every ACK until it has received both DATA frames.
        // Its alarm makes a stop-and-wait regression fail instead of hanging.
        let script = r#"
import signal, struct, sys, zlib
signal.alarm(10)
def exact(n):
    out = b''
    while len(out) < n:
        data = sys.stdin.buffer.read(n - len(out))
        if not data: raise EOFError()
        out += data
    return out
def receive():
    header = exact(9)
    assert header[:4] == b'FLSW'
    return header[4], exact(struct.unpack_from('<I', header, 5)[0])
def emit(op, payload):
    sys.stdout.buffer.write(b'FLSW' + bytes([op]) + struct.pack('<I', len(payload)) + payload)
    sys.stdout.buffer.flush()
size = 1 << 30
emit(0x81, struct.pack('<BQ', 1, size))
assert receive() == (10, b'')
emit(0x89, struct.pack('<Q', size))
frames = [receive(), receive()]
offset = 0
for op, payload in frames:
    assert op == 1
    n = struct.unpack_from('<I', payload)[0]
    assert len(payload) == n + 8
    assert zlib.crc32(payload[4:-4]) == struct.unpack_from('<I', payload, len(payload) - 4)[0]
    emit(0x82, struct.pack('<BQQ', 1, offset, n))
    offset += n
assert receive() == (4, b'')
emit(0x82, struct.pack('<BQQ', 4, offset, 0))
assert receive() == (5, b'')
emit(0x85, struct.pack('<Q', offset))
"#;
        let child = Command::new("python3")
            .args(["-u", "-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut session = Session::new(child, mpsc::unbounded_channel().0, 2 * CHUNK_SIZE).unwrap();
        session.write(b"first").unwrap();
        session.flush_pending().unwrap();
        session.write(b"second").unwrap();
        session.flush_pending().unwrap();
        assert_eq!(session.finish(false).unwrap(), 11);
    }

    #[test]
    fn in_flight_bytes_apply_backpressure_and_errors_wake_waiters() {
        use std::time::Duration;
        let flow = Arc::new(FlowControl::new(8));
        flow.reserve(6).unwrap();
        let (tx, rx) = std_mpsc::channel();
        let waiter = Arc::clone(&flow);
        let thread = std::thread::spawn(move || {
            tx.send(waiter.reserve(3)).unwrap();
        });
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(std_mpsc::RecvTimeoutError::Timeout)
        ));
        flow.complete(6);
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        thread.join().unwrap();
        flow.complete(3);
        flow.reserve(8).unwrap();
        let (tx, rx) = std_mpsc::channel();
        let waiter = Arc::clone(&flow);
        let thread = std::thread::spawn(move || {
            tx.send(waiter.reserve(1)).unwrap();
        });
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(std_mpsc::RecvTimeoutError::Timeout)
        ));
        flow.fail(&io::Error::other("remote failed"));
        let error = rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.to_string(), "remote failed");
        thread.join().unwrap();
        assert!(flow.wait_idle().is_err());
    }

    #[test]
    fn native_crc_error_is_propagated() {
        let device = tempfile::NamedTempFile::new().unwrap();
        device.as_file().set_len(32).unwrap();
        let mut session = native_session(device.path());
        let mut frame = encode_data_frame(b"test").unwrap();
        *frame.last_mut().unwrap() ^= 1;
        session.queue_frame(OP_DATA, 0, 4, &frame).unwrap();
        let error = session.finish(false).unwrap_err();
        assert!(error.to_string().contains("CRC mismatch"), "{error}");
        assert!(error.to_string().contains("opcode 0x01"), "{error}");
    }
}
