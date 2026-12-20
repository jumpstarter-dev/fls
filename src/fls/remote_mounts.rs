//! Filesystems on a remote (SSH) flash target.
//!
//! Before flashing, the client lists the filesystems that live on the target
//! device and refuses to overwrite any that are mounted read-write (unless
//! `--remount-ro` or `--force`). After a successful flash, `--reboot` reboots
//! the target. Everything here uses the target's own shell commands over SSH;
//! the write head is not involved. This module holds the pure parts: the
//! commands to run and the parsing of their output.

/// Remote operating systems with mount handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TargetOs {
    Linux,
    Qnx,
}

impl TargetOs {
    pub(crate) fn from_uname(os: &str) -> Option<Self> {
        match os {
            "Linux" => Some(Self::Linux),
            "QNX" => Some(Self::Qnx),
            _ => None,
        }
    }
}

/// A filesystem mounted from the target device (or one of its partitions).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteMount {
    pub mountpoint: String,
    pub source: String,
    /// Device number (`major:minor`) on Linux; `None` on QNX.
    pub dev_id: Option<String>,
    /// Linux: the block device node (e.g. `/dev/mmcblk0p2`, even when the
    /// mount table says `/dev/root`); `None` on QNX.
    pub block_device: Option<String>,
    /// Linux: mounted from the whole target device rather than a partition.
    pub whole_disk: bool,
    /// `Some` when the OS reports it (Linux: superblock options); `None`
    /// when unknown (QNX), which is treated as possibly writable.
    pub read_only: Option<bool>,
}

impl RemoteMount {
    pub(crate) fn may_be_writable(&self) -> bool {
        self.read_only != Some(true)
    }
}

/// Result of the pre-flash probe.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Probe {
    /// The target device could be resolved (Linux: found in /sys/class/block).
    pub resolved: bool,
    /// Filesystems mounted from the target device.
    pub mounts: Vec<RemoteMount>,
    /// The directory the write head is uploaded to lives on the target
    /// device (it would be overwritten while running).
    pub upload_dir_on_device: bool,
}

const MOUNTINFO_MARK: &str = "FLS_MOUNTINFO";

/// Shell command listing the target device's numbers and the mount table.
/// `quoted_device` must already be shell-quoted.
pub(crate) fn probe_command(os: TargetOs, quoted_device: &str) -> String {
    match os {
        TargetOs::Linux => format!(
            "d=$(readlink -f {quoted_device} 2>/dev/null); [ -n \"$d\" ] || d={quoted_device}; \
             b=${{d##*/}}; \
             for f in /sys/class/block/$b/dev /sys/class/block/$b/$b*/dev; do \
             [ -r \"$f\" ] && n=${{f%/dev}} && echo \"DEV $(cat \"$f\") ${{n##*/}}\"; done; \
             echo {MOUNTINFO_MARK}; cat /proc/self/mountinfo"
        ),
        TargetOs::Qnx => "PATH=/proc/boot:/usr/bin:/bin:/sbin:$PATH; mount".to_string(),
    }
}

/// Decode the octal escapes (`\040` etc.) used in /proc/self/mountinfo.
fn unescape_mountinfo(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 4 <= bytes.len() {
            let digits = &bytes[i + 1..i + 4];
            if digits.iter().all(|b| (b'0'..=b'7').contains(b)) {
                let value = digits
                    .iter()
                    .fold(0u32, |acc, d| acc * 8 + u32::from(d - b'0'));
                if let Ok(value) = u8::try_from(value) {
                    out.push(value);
                    i += 4;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// One /proc/self/mountinfo entry: (dev_id, mountpoint, source, superblock read-only).
fn parse_mountinfo_line(line: &str) -> Option<(String, String, String, bool)> {
    let fields: Vec<&str> = line.split_whitespace().collect();
    let sep = fields.iter().position(|f| *f == "-")?;
    if sep < 6 || fields.len() < sep + 4 {
        return None;
    }
    let dev_id = fields[2].to_string();
    let mountpoint = unescape_mountinfo(fields[4]);
    let source = unescape_mountinfo(fields[sep + 2]);
    // The superblock options decide whether the filesystem can still write
    // (a per-mount "ro" bind mount does not stop other mounts of it).
    let super_ro = fields[sep + 3].split(',').any(|o| o == "ro");
    Some((dev_id, mountpoint, source, super_ro))
}

/// Is `path` at or below `mountpoint`?
fn path_under(path: &str, mountpoint: &str) -> bool {
    mountpoint == "/"
        || path == mountpoint
        || path
            .strip_prefix(mountpoint)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Parse the Linux probe output. `upload_path` is where the write head will
/// be uploaded (to detect it living on the target device).
pub(crate) fn parse_linux_probe(text: &str, upload_path: &str) -> Probe {
    // "DEV <major:minor> <name>"; the first line is the whole device.
    let mut devs: Vec<(String, Option<String>)> = Vec::new();
    let mut lines = text.lines();
    for line in lines.by_ref() {
        let line = line.trim();
        if line == MOUNTINFO_MARK {
            break;
        }
        if let Some(rest) = line.strip_prefix("DEV ") {
            let mut parts = rest.split_whitespace();
            if let Some(id) = parts.next() {
                devs.push((id.to_string(), parts.next().map(|n| format!("/dev/{n}"))));
            }
        }
    }
    let ids: Vec<&String> = devs.iter().map(|(id, _)| id).collect();
    let entries: Vec<_> = lines.filter_map(parse_mountinfo_line).collect();
    let mounts = entries
        .iter()
        .filter_map(|(id, mountpoint, source, ro)| {
            let index = devs.iter().position(|(d, _)| d == id)?;
            Some(RemoteMount {
                mountpoint: mountpoint.clone(),
                source: source.clone(),
                dev_id: Some(id.clone()),
                block_device: devs[index].1.clone(),
                whole_disk: index == 0,
                read_only: Some(*ro),
            })
        })
        .collect();
    // The mount holding the upload path is the one with the longest
    // matching mountpoint (later entries win on ties: they're on top).
    let upload_dir_on_device = entries
        .iter()
        .filter(|(_, mountpoint, ..)| path_under(upload_path, mountpoint))
        .max_by_key(|(_, mountpoint, ..)| mountpoint.len())
        .is_some_and(|(id, ..)| ids.contains(&id));
    Probe {
        resolved: !ids.is_empty(),
        mounts,
        upload_dir_on_device,
    }
}

/// Parse QNX `mount` output (`<special> on <mountpoint> type <type>`).
/// Partitions of `/dev/emmc0` are `/dev/emmc0t<type>[.<n>]`. QNX doesn't
/// report read-only state, so mounts are treated as possibly writable.
pub(crate) fn parse_qnx_mounts(text: &str, device: &str) -> Probe {
    let on_device = |special: &str| {
        special == device
            || special
                .strip_prefix(device)
                .and_then(|rest| rest.strip_prefix('t'))
                .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()))
    };
    let mounts = text
        .lines()
        .filter_map(|line| {
            let (special, rest) = line.trim().split_once(" on ")?;
            let mountpoint = rest.rsplit_once(" type ").map_or(rest, |(mp, _)| mp);
            on_device(special).then(|| RemoteMount {
                mountpoint: mountpoint.to_string(),
                source: special.to_string(),
                dev_id: None,
                block_device: None,
                whole_disk: false,
                read_only: None,
            })
        })
        .collect();
    Probe {
        resolved: true,
        mounts,
        upload_dir_on_device: false,
    }
}

/// Mountpoints to remount read-only: one per filesystem (Linux dedupes bind
/// mounts by device number), deepest first. Mountpoints are shell-quoted by
/// `quote`.
pub(crate) fn remount_ro_command(
    os: TargetOs,
    mounts: &[RemoteMount],
    quote: impl Fn(&str) -> String,
) -> String {
    let mut targets: Vec<&RemoteMount> = Vec::new();
    for mount in mounts.iter().filter(|m| m.may_be_writable()) {
        let duplicate = mount.dev_id.is_some() && targets.iter().any(|t| t.dev_id == mount.dev_id);
        if !duplicate {
            targets.push(mount);
        }
    }
    targets.sort_by_key(|m| std::cmp::Reverse(m.mountpoint.len()));
    let (prefix, remount) = match os {
        TargetOs::Linux => ("", "mount -o remount,ro"),
        TargetOs::Qnx => ("PATH=/proc/boot:/usr/bin:/bin:/sbin:$PATH; ", "mount -ur"),
    };
    let mut command = format!("{prefix}sync");
    for mount in targets {
        command.push_str(&format!(" && {remount} {}", quote(&mount.mountpoint)));
    }
    command
}

/// Block devices the write head should mark read-only (`--ro`) while it
/// flashes: every partition of the target with a mounted filesystem, deduped.
/// Mounts it can't guard (QNX, unresolved names, or a filesystem on the whole
/// device, which the flash itself must write through) are returned separately.
pub(crate) fn guard_devices(mounts: &[RemoteMount]) -> (Vec<String>, Vec<&RemoteMount>) {
    let mut guards: Vec<String> = Vec::new();
    let mut unguarded = Vec::new();
    for mount in mounts {
        match &mount.block_device {
            Some(device) if !mount.whole_disk => {
                if !guards.contains(device) {
                    guards.push(device.clone());
                }
            }
            _ => unguarded.push(mount),
        }
    }
    (guards, unguarded)
}

pub(crate) const REBOOT_READY: &str = "FLS_REBOOT_READY";
pub(crate) const REBOOTING: &str = "FLS_REBOOTING";
pub(crate) const REBOOT_FAILED: &str = "FLS_REBOOT_FAILED";

/// Control session opened *before* the flash: it waits for `reboot` on
/// stdin. Logging in again after the flash can fail (the running system's
/// cached view of the old filesystem no longer matches the device), so the
/// session that reboots must already exist. EOF (flash failed) exits
/// without rebooting.
pub(crate) fn reboot_session_command(os: TargetOs) -> String {
    let (prefix, reboot) = match os {
        TargetOs::Linux => ("", "sync; reboot -f"),
        TargetOs::Qnx => ("PATH=/proc/boot:/usr/bin:/bin:/sbin:$PATH; ", "shutdown -f"),
    };
    // HUP/PIPE are ignored once rebooting so the client hanging up (or the
    // network going down) can't stop the shell before the reboot command.
    format!(
        "{prefix}echo {REBOOT_READY}; read -r go && [ \"$go\" = reboot ] && \
         {{ trap '' HUP PIPE; echo {REBOOTING}; {reboot} || echo \"{REBOOT_FAILED} $?\"; }}"
    )
}

/// Error text when writable filesystems block the flash.
pub(crate) fn refusal_message(device: &str, writable: &[&RemoteMount]) -> String {
    let mut message =
        format!("Refusing to flash {device}: filesystems on it are mounted and may be writable:\n");
    for mount in writable {
        let state = match mount.read_only {
            Some(false) => "read-write",
            _ => "read-only state unknown",
        };
        message.push_str(&format!(
            "  {} on {} ({state})\n",
            mount.source, mount.mountpoint
        ));
    }
    message.push_str(
        "Pass --remount-ro to remount them read-only first (add --reboot to reboot \
         into the new image afterwards), or --force to flash anyway.",
    );
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOUNTINFO: &str = "\
DEV 179:0 mmcblk0
DEV 179:1 mmcblk0p1
DEV 179:2 mmcblk0p2
FLS_MOUNTINFO
16 1 179:2 / / rw,relatime - ext4 /dev/root rw
17 16 0:5 / /dev rw,relatime - devtmpfs devtmpfs rw,size=40000k
18 16 0:21 / /tmp rw,relatime - tmpfs tmpfs rw
19 16 179:1 / /boot\\040files ro,relatime - vfat /dev/mmcblk0p1 ro
20 16 179:2 /etc /mnt/etc-bind rw,relatime - ext4 /dev/root rw
21 16 8:1 / /data rw,relatime - ext4 /dev/sda1 rw
";

    #[test]
    fn linux_probe_finds_device_mounts_by_number() {
        let probe = parse_linux_probe(MOUNTINFO, "/tmp/fls-wh");
        assert!(probe.resolved);
        assert!(!probe.upload_dir_on_device);
        let mounts: Vec<_> = probe
            .mounts
            .iter()
            .map(|m| (m.mountpoint.as_str(), m.source.as_str(), m.read_only))
            .collect();
        // /dev/root is matched through 179:2; /data (8:1) is another disk.
        assert_eq!(
            mounts,
            vec![
                ("/", "/dev/root", Some(false)),
                ("/boot files", "/dev/mmcblk0p1", Some(true)),
                ("/mnt/etc-bind", "/dev/root", Some(false)),
            ]
        );
    }

    #[test]
    fn linux_probe_detects_upload_dir_on_device() {
        let without_tmpfs: String = MOUNTINFO
            .lines()
            .filter(|l| !l.contains(" /tmp "))
            .map(|l| format!("{l}\n"))
            .collect();
        assert!(parse_linux_probe(&without_tmpfs, "/tmp/fls-wh").upload_dir_on_device);
    }

    #[test]
    fn linux_probe_unresolved_device() {
        let probe = parse_linux_probe(
            "FLS_MOUNTINFO\n16 1 179:2 / / rw - ext4 /dev/root rw\n",
            "/tmp/x",
        );
        assert!(!probe.resolved);
        assert!(probe.mounts.is_empty());
    }

    #[test]
    fn qnx_mounts_match_partitions() {
        let text = "\
/dev/emmc0t177 on / type qnx6
/dev/emmc0t178.1 on /data type qnx6
/dev/emmc01t177 on /other type qnx6
/dev/shmem on /dev/shmem
ifs on /proc/boot type ifs
";
        let probe = parse_qnx_mounts(text, "/dev/emmc0");
        let mounts: Vec<_> = probe.mounts.iter().map(|m| m.mountpoint.as_str()).collect();
        assert_eq!(mounts, vec!["/", "/data"]);
        assert!(probe.mounts.iter().all(|m| m.may_be_writable()));
    }

    #[test]
    fn remount_command_dedupes_and_orders() {
        let probe = parse_linux_probe(MOUNTINFO, "/tmp/fls-wh");
        let quote = |s: &str| format!("'{s}'");
        assert_eq!(
            remount_ro_command(TargetOs::Linux, &probe.mounts, quote),
            "sync && mount -o remount,ro '/'"
        );
        let qnx = parse_qnx_mounts(
            "/dev/emmc0t177 on / type qnx6\n/dev/emmc0t178 on /data type qnx6\n",
            "/dev/emmc0",
        );
        assert_eq!(
            remount_ro_command(TargetOs::Qnx, &qnx.mounts, quote),
            "PATH=/proc/boot:/usr/bin:/bin:/sbin:$PATH; sync && mount -ur '/data' && mount -ur '/'"
        );
    }

    #[test]
    fn refusal_lists_writable_mounts() {
        let probe = parse_linux_probe(MOUNTINFO, "/tmp/fls-wh");
        let writable: Vec<_> = probe
            .mounts
            .iter()
            .filter(|m| m.may_be_writable())
            .collect();
        let message = refusal_message("/dev/mmcblk0", &writable);
        assert!(message.contains("/dev/root on / (read-write)"));
        assert!(!message.contains("/boot files"));
        assert!(message.contains("--remount-ro"));
        assert!(message.contains("--force"));
    }

    #[test]
    fn guard_devices_resolves_partitions() {
        let probe = parse_linux_probe(MOUNTINFO, "/tmp/fls-wh");
        let (guards, unguarded) = guard_devices(&probe.mounts);
        // /dev/root and its bind mount resolve to the same partition.
        assert_eq!(guards, vec!["/dev/mmcblk0p2", "/dev/mmcblk0p1"]);
        assert!(unguarded.is_empty());
        let whole = parse_linux_probe(
            "DEV 179:0 mmcblk0\nFLS_MOUNTINFO\n16 1 179:0 / /mnt ro - ext4 /dev/mmcblk0 ro\n",
            "/tmp/x",
        );
        let (guards, unguarded) = guard_devices(&whole.mounts);
        assert!(guards.is_empty());
        assert_eq!(unguarded[0].mountpoint, "/mnt");
        let qnx = parse_qnx_mounts("/dev/emmc0t177 on / type qnx6\n", "/dev/emmc0");
        assert_eq!(guard_devices(&qnx.mounts).1.len(), 1);
    }

    #[test]
    fn os_mapping() {
        assert_eq!(TargetOs::from_uname("Linux"), Some(TargetOs::Linux));
        assert_eq!(TargetOs::from_uname("QNX"), Some(TargetOs::Qnx));
        assert_eq!(TargetOs::from_uname("Darwin"), None);
    }
}
