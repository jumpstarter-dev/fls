use std::{env, fs, path::PathBuf};

// Write head artifacts embedded into the binary, named flswh-<arch>-<os>.
// Any artifact that was not built at cargo-build time becomes an empty
// placeholder; the remote-platform selection in ssh_writer.rs rejects
// empty entries and tells the user to build it or pass --wh-bin.
const WRITE_HEADS: &[&str] = &[
    "flswh-aarch64-qnx7",
    "flswh-aarch64-linux",
    "flswh-arm-linux",
    "flswh-x86_64-linux",
    "flswh-aarch64-darwin",
    "flswh-x86_64-darwin",
];

fn main() {
    for wh in WRITE_HEADS {
        let src = format!("remote/{wh}");
        let out = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join(wh);
        if std::path::Path::new(&src).exists() {
            fs::copy(&src, &out).expect("copy write head");
        } else {
            fs::write(&out, []).expect("create empty write-head placeholder");
        }
        println!("cargo:rerun-if-changed={src}");
    }
}
