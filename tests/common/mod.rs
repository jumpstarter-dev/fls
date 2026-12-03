// Shared test utilities
use flate2::write::GzEncoder;
use flate2::Compression;
use liblzma::write::XzEncoder;
use std::io::Write;

/// Generate deterministic test data of a given size
#[allow(dead_code)]
pub fn create_test_data(size: usize) -> Vec<u8> {
    // Create a repeating pattern for easier debugging
    let pattern = b"TESTDATA";
    let mut data = Vec::with_capacity(size);

    for i in 0..size {
        data.push(pattern[i % pattern.len()]);
    }

    data
}

/// Compress data using xz compression
#[allow(dead_code)]
pub fn compress_xz(data: &[u8]) -> Vec<u8> {
    let mut encoder = XzEncoder::new(Vec::new(), 6);
    encoder
        .write_all(data)
        .expect("Failed to write to xz encoder");
    encoder.finish().expect("Failed to finish xz compression")
}

/// Compress data using gzip compression
#[allow(dead_code)]
pub fn compress_gz(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(data)
        .expect("Failed to write to gz encoder");
    encoder.finish().expect("Failed to finish gz compression")
}

/// One chunk of an Android sparse image fixture (4096-byte blocks).
#[allow(dead_code)]
pub enum SparseChunk<'a> {
    /// Data; its length must be a whole number of blocks.
    Raw(&'a [u8]),
    /// A 4-byte pattern repeated over this many blocks.
    Fill([u8; 4], u32),
    /// This many blocks the flasher leaves untouched.
    DontCare(u32),
}

/// Build a sparse image and the bytes it expands to on a freshly truncated
/// destination, where DONT_CARE regions read back as zeros.
#[allow(dead_code)]
pub fn sparse_image(chunks: &[SparseChunk]) -> (Vec<u8>, Vec<u8>) {
    const BLOCK: usize = 4096;
    let mut body = Vec::new();
    let mut expanded = Vec::new();
    let mut total_blocks = 0u32;
    for chunk in chunks {
        let (chunk_type, blocks, payload, output) = match chunk {
            SparseChunk::Raw(data) => {
                assert_eq!(data.len() % BLOCK, 0, "RAW data must be whole blocks");
                (
                    0xCAC1u16,
                    (data.len() / BLOCK) as u32,
                    data.to_vec(),
                    data.to_vec(),
                )
            }
            SparseChunk::Fill(pattern, blocks) => (
                0xCAC2,
                *blocks,
                pattern.to_vec(),
                pattern.repeat(*blocks as usize * BLOCK / 4),
            ),
            SparseChunk::DontCare(blocks) => (
                0xCAC3,
                *blocks,
                Vec::new(),
                vec![0; *blocks as usize * BLOCK],
            ),
        };
        body.extend(chunk_type.to_le_bytes());
        body.extend(0u16.to_le_bytes()); // reserved
        body.extend(blocks.to_le_bytes());
        body.extend((12 + payload.len() as u32).to_le_bytes());
        body.extend(payload);
        expanded.extend(output);
        total_blocks += blocks;
    }
    let mut image = Vec::with_capacity(28 + body.len());
    image.extend(0xED26FF3Au32.to_le_bytes()); // magic
    image.extend(1u16.to_le_bytes()); // major
    image.extend(0u16.to_le_bytes()); // minor
    image.extend(28u16.to_le_bytes()); // file header size
    image.extend(12u16.to_le_bytes()); // chunk header size
    image.extend((BLOCK as u32).to_le_bytes());
    image.extend(total_blocks.to_le_bytes());
    image.extend((chunks.len() as u32).to_le_bytes());
    image.extend(0u32.to_le_bytes()); // checksum
    image.extend(body);
    (image, expanded)
}

/// A zero-dominated sparse image shaped like default img2simg output: data
/// around a 16 MiB zero FILL, short fills, and a trailing DONT_CARE.
#[allow(dead_code)]
pub fn zero_heavy_sparse_image() -> (Vec<u8>, Vec<u8>) {
    let data_a: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
    let data_b = create_test_data(2 * 4096);
    sparse_image(&[
        SparseChunk::Raw(&data_a),
        SparseChunk::Fill([0; 4], 4096), // 16 MiB: zeroed without writing
        SparseChunk::Raw(&data_b),
        SparseChunk::Fill([0; 4], 1), // one block: written as data
        SparseChunk::Fill([0x12, 0x34, 0x56, 0x78], 2),
        SparseChunk::DontCare(1024), // trailing: the output must still reach full size
    ])
}

/// Assert `device` holds exactly `expected`, with its long zero runs left as holes.
#[allow(dead_code)]
pub fn assert_sparse_flash(device: &std::path::Path, expected: &[u8], case: &str) {
    use std::os::unix::fs::MetadataExt;

    let written = std::fs::read(device).unwrap();
    assert_eq!(written.len(), expected.len(), "{case}: output size");
    assert!(written == expected, "{case}: output content differs");
    let allocated = std::fs::metadata(device).unwrap().blocks() * 512;
    assert!(
        allocated < 4 * 1024 * 1024,
        "{case}: {allocated} bytes allocated; zero runs were written as data"
    );
}
