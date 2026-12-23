//! Parallel decoding of an xz stream that is still arriving.
//!
//! An image compressed with several threads consists of independent blocks whose
//! headers declare their sizes. A splitter thread finds the block boundaries and
//! gives every block its own decoder thread, which starts on the first bytes
//! rather than when the whole block is there. The output is reassembled in order.
//!
//! An image compressed with one thread does not declare block sizes. It cannot be
//! split, so all of it goes to one decoder thread.

use lzma_turbo::crc::crc32;
use lzma_turbo::xz::block::header_size_from_first_byte;
use lzma_turbo::xz::stream::{STREAM_HEADER_SIZE, XZ_FOOTER_MAGIC};
use lzma_turbo::xz::{
    vli, BlockHeader, StreamFlags, StreamHeader, XzIndexRecord, XzOptions, XzReader,
};
use lzma_turbo::Lzma2Decoder;
use std::io::{self, Cursor, Read};
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex};

const INPUT_CHUNK: usize = 256 * 1024;
const OUTPUT_CHUNK: usize = 1024 * 1024;
/// Chunks buffered on each side of a block that is too large to be held whole.
const STREAMED_CHUNKS: usize = 4;

/// Decode on the calling thread.
pub(crate) fn serial_reader<R: Read>(input: R, memlimit: u64) -> XzReader<R> {
    XzReader::with_options(input, XzOptions::default().with_memory_limit(memlimit))
}

/// Decode up to `threads` blocks at once, as far as `memlimit` bytes allow. A block
/// that does not fit is decoded on its own without being held in memory; only a
/// dictionary over the limit is an error.
pub(crate) fn parallel_reader<R: Read + Send + 'static>(
    input: R,
    threads: usize,
    memlimit: u64,
) -> io::Result<ParallelReader> {
    let (blocks_tx, blocks) = channel();
    let splitter = Splitter {
        input,
        blocks: blocks_tx,
        budget: Arc::new(Budget {
            threads,
            memlimit,
            used: Mutex::new(Used::default()),
            freed: Condvar::new(),
        }),
    };
    std::thread::Builder::new()
        .name("xz-splitter".to_string())
        .spawn(move || splitter.run())?;
    Ok(ParallelReader {
        blocks,
        current: None,
        chunk: Cursor::default(),
    })
}

pub(crate) struct ParallelReader {
    /// The blocks in file order, then `None` at the end of the file.
    blocks: Receiver<io::Result<Option<Block>>>,
    current: Option<Block>,
    chunk: Cursor<Vec<u8>>,
}

struct Block {
    /// Decoded chunks, then an empty one at the end of the block.
    output: Receiver<io::Result<Vec<u8>>>,
    _reservation: Reservation,
}

impl Read for ParallelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let died = |_| io::Error::other("xz decoder thread died");
        loop {
            let n = self.chunk.read(buf)?;
            if n > 0 || buf.is_empty() {
                return Ok(n);
            }
            match &self.current {
                Some(block) => {
                    let chunk = block.output.recv().map_err(died)??;
                    if chunk.is_empty() {
                        self.current = None;
                    }
                    self.chunk = Cursor::new(chunk);
                }
                None => match self.blocks.recv().map_err(died)?? {
                    Some(block) => self.current = Some(block),
                    None => return Ok(0),
                },
            }
        }
    }
}

/// Bounds the blocks in flight, by number and by the memory they may hold.
struct Budget {
    threads: usize,
    memlimit: u64,
    used: Mutex<Used>,
    freed: Condvar,
}

#[derive(Default)]
struct Used {
    blocks: usize,
    bytes: u64,
}

/// Held until a block's output has been consumed.
struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Budget {
    /// Wait until the block fits. One that never will is let in alone.
    fn reserve(self: &Arc<Self>, bytes: u64) -> Reservation {
        let mut used = self
            .freed
            .wait_while(self.used.lock().unwrap(), |used| {
                used.blocks > 0
                    && (used.blocks >= self.threads
                        || used.bytes.saturating_add(bytes) > self.memlimit)
            })
            .unwrap();
        used.blocks += 1;
        used.bytes = used.bytes.saturating_add(bytes);
        Reservation {
            budget: self.clone(),
            bytes,
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut used = self.budget.used.lock().unwrap();
        used.blocks -= 1;
        used.bytes = used.bytes.saturating_sub(self.bytes);
        self.budget.freed.notify_one();
    }
}

struct Splitter<R> {
    input: R,
    blocks: Sender<io::Result<Option<Block>>>,
    budget: Arc<Budget>,
}

/// Why the splitter stopped before the end of the file.
enum Stop {
    Failed(io::Error),
    /// A decoder thread is gone: its block failed, which the reader learns from
    /// the block itself, or the reader was dropped.
    Disconnected,
}

impl From<io::Error> for Stop {
    fn from(e: io::Error) -> Self {
        Stop::Failed(e)
    }
}

fn invalid(message: &str) -> Stop {
    Stop::Failed(io::Error::new(io::ErrorKind::InvalidData, message))
}

impl<R: Read> Splitter<R> {
    fn run(mut self) {
        let end = match self.split() {
            Ok(()) => Ok(None),
            Err(Stop::Failed(e)) => Err(e),
            Err(Stop::Disconnected) => return,
        };
        let _ = self.blocks.send(end);
    }

    fn split(&mut self) -> Result<(), Stop> {
        let mut header = [0; STREAM_HEADER_SIZE];
        self.input.read_exact(&mut header)?;
        loop {
            let flags = StreamHeader::parse(&header).map_err(format_error)?.flags;
            let mut records = Vec::new();
            loop {
                let mut block_header = vec![0; 1];
                self.input.read_exact(&mut block_header)?;
                let Some(size) = header_size_from_first_byte(block_header[0]) else {
                    break; // The index follows the last block.
                };
                block_header.resize(size, 0);
                self.input.read_exact(&mut block_header[1..])?;
                let parsed = BlockHeader::parse(&block_header).map_err(format_error)?;
                let start = [&header[..], &block_header].concat();
                match (
                    parsed.unpadded_size(flags.check.size()),
                    parsed.uncompressed_size,
                ) {
                    (Some(unpadded_size), Some(uncompressed_size)) => {
                        let record = XzIndexRecord {
                            unpadded_size,
                            uncompressed_size,
                        };
                        self.decode_block(start, &parsed, record, flags)?;
                        records.push(record);
                    }
                    _ if records.is_empty() => return self.decode_rest(start),
                    _ => return Err(invalid("xz blocks with and without sizes in one stream")),
                }
            }

            // The first byte of the tail has been read as the block header size.
            let expected = stream_tail(&records, flags);
            let mut tail = vec![0; expected.len() - 1];
            self.input.read_exact(&mut tail)?;
            if tail != expected[1..] {
                return Err(invalid("xz index does not match the blocks"));
            }

            match self.next_stream_header()? {
                Some(next) => header = next,
                None => return Ok(()),
            }
        }
    }

    /// Hand one block to a decoder thread, as an xz file of its own.
    fn decode_block(
        &mut self,
        start: Vec<u8>,
        header: &BlockHeader,
        record: XzIndexRecord,
        flags: StreamFlags,
    ) -> Result<(), Stop> {
        let packed = record
            .padded_size()
            .ok_or_else(|| invalid("xz block size overflows"))?;
        let dictionary = Lzma2Decoder::capped_window_len(
            header.chain.dict_prop,
            record.uncompressed_size.try_into().unwrap_or(u32::MAX),
        )
        .map_err(io::Error::from)?;
        let bytes = packed
            .saturating_add(record.uncompressed_size)
            .saturating_add(dictionary as u64);
        let input = self.spawn_decoder(bytes)?;
        let send = |chunk| input.send(chunk).map_err(|_| Stop::Disconnected);

        send(start)?;
        let mut left = packed - header.header_size as u64;
        while left > 0 {
            let mut chunk = vec![0; left.min(INPUT_CHUNK as u64) as usize];
            self.input.read_exact(&mut chunk)?;
            left -= chunk.len() as u64;
            send(chunk)?;
        }
        send(stream_tail(&[record], flags))
    }

    /// Hand everything that is left to one decoder thread.
    fn decode_rest(&mut self, start: Vec<u8>) -> Result<(), Stop> {
        let input = self.spawn_decoder(u64::MAX)?;
        let mut chunk = start;
        while !chunk.is_empty() {
            input.send(chunk).map_err(|_| Stop::Disconnected)?;
            chunk = Vec::with_capacity(INPUT_CHUNK);
            (&mut self.input)
                .take(INPUT_CHUNK as u64)
                .read_to_end(&mut chunk)?;
        }
        Ok(())
    }

    /// Start a decoder thread once `bytes`, the most it may hold, fit in the budget.
    fn spawn_decoder(&self, bytes: u64) -> Result<SyncSender<Vec<u8>>, Stop> {
        let reservation = self.budget.reserve(bytes);
        let memlimit = self.budget.memlimit;
        // A block that fits must not hold up the splitter or wait for the reader:
        // that would stop the blocks after it.
        let chunks = |size: usize| match bytes <= memlimit {
            true => bytes as usize / size + STREAMED_CHUNKS,
            false => STREAMED_CHUNKS,
        };
        let (input_tx, input) = sync_channel(chunks(INPUT_CHUNK));
        let (output_tx, output) = sync_channel(chunks(OUTPUT_CHUNK));
        std::thread::Builder::new()
            .name("xz-decoder".to_string())
            .spawn(move || decode(ChunkReader::new(input), output_tx, memlimit))?;
        self.blocks
            .send(Ok(Some(Block {
                output,
                _reservation: reservation,
            })))
            .map_err(|_| Stop::Disconnected)?;
        Ok(input_tx)
    }

    /// Skip stream padding; `None` at the end of the file.
    fn next_stream_header(&mut self) -> Result<Option<[u8; STREAM_HEADER_SIZE]>, Stop> {
        let mut header = [0; STREAM_HEADER_SIZE];
        loop {
            let mut word = Vec::with_capacity(4);
            (&mut self.input).take(4).read_to_end(&mut word)?;
            match word[..] {
                [] => return Ok(None),
                [0, 0, 0, 0] => {}
                [_, _, _, _] => {
                    header[..4].copy_from_slice(&word);
                    self.input.read_exact(&mut header[4..])?;
                    return Ok(Some(header));
                }
                _ => return Err(invalid("trailing data after the xz stream")),
            }
        }
    }
}

fn format_error(kind: lzma_turbo::XzErrorKind) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, kind.to_string())
}

fn decode(input: ChunkReader, output: SyncSender<io::Result<Vec<u8>>>, memlimit: u64) {
    let mut reader = serial_reader(input, memlimit);
    loop {
        let mut chunk = Vec::with_capacity(OUTPUT_CHUNK);
        let result = (&mut reader)
            .take(OUTPUT_CHUNK as u64)
            .read_to_end(&mut chunk);
        let last = !matches!(result, Ok(n) if n > 0);
        if output.send(result.map(|_| chunk)).is_err() || last {
            return;
        }
    }
}

struct ChunkReader {
    chunks: Receiver<Vec<u8>>,
    current: Cursor<Vec<u8>>,
}

impl ChunkReader {
    fn new(chunks: Receiver<Vec<u8>>) -> Self {
        Self {
            chunks,
            current: Cursor::default(),
        }
    }
}

impl Read for ChunkReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let n = self.current.read(buf)?;
            if n > 0 || buf.is_empty() {
                return Ok(n);
            }
            match self.chunks.recv() {
                Ok(chunk) => self.current = Cursor::new(chunk),
                // The decoder reports input that ends too early.
                Err(_) => return Ok(0),
            }
        }
    }
}

/// The index and footer of a stream made of these blocks.
fn stream_tail(records: &[XzIndexRecord], flags: StreamFlags) -> Vec<u8> {
    let mut index = vec![0];
    vli::push(records.len() as u64, &mut index);
    for record in records {
        vli::push(record.unpadded_size, &mut index);
        vli::push(record.uncompressed_size, &mut index);
    }
    index.resize(index.len().next_multiple_of(4), 0);
    index.extend(crc32(&index).to_le_bytes());

    let mut footer = (index.len() as u32 / 4 - 1).to_le_bytes().to_vec();
    footer.extend(flags.raw);
    index.extend(crc32(&footer).to_le_bytes());
    index.extend(footer);
    index.extend(XZ_FOOTER_MAGIC);
    index
}

#[cfg(test)]
mod tests {
    use super::*;
    use liblzma::stream::{Check, MtStreamBuilder};
    use liblzma::write::XzEncoder;
    use std::io::Write;

    const MB: u64 = 1024 * 1024;

    /// Data that compresses a little and never repeats.
    fn data(len: usize) -> Vec<u8> {
        let mut state = 1u64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8 & 0x1f
            })
            .collect()
    }

    /// Compress into blocks with sizes in their headers, as `xz -T0` does.
    fn compress(data: &[u8], block_size: u64, check: Check) -> Vec<u8> {
        let stream = MtStreamBuilder::new()
            .preset(1)
            .threads(2)
            .block_size(block_size)
            .check(check)
            .encoder()
            .unwrap();
        let mut encoder = XzEncoder::new_stream(Vec::new(), stream);
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    /// Compress into one block without sizes, as `xz -T1` does.
    fn compress_unsized(data: &[u8]) -> Vec<u8> {
        let mut encoder = XzEncoder::new(Vec::new(), 1);
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    fn decompress(xz: Vec<u8>, threads: usize, memlimit: u64) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        parallel_reader(Cursor::new(xz), threads, memlimit)?.read_to_end(&mut out)?;
        Ok(out)
    }

    #[test]
    fn blocks_are_reassembled_in_order() {
        let data = data(5_000_001);
        for check in [Check::None, Check::Crc32, Check::Crc64, Check::Sha256] {
            let xz = compress(&data, 300_007, check);
            for (threads, memlimit) in [(1, 256 * MB), (4, 256 * MB), (64, 256 * MB)] {
                let out = decompress(xz.clone(), threads, memlimit).unwrap();
                assert!(out == data, "{check:?}, {threads} threads");
            }
        }
    }

    #[test]
    fn a_block_over_the_memory_limit_is_streamed() {
        let data = data(24_000_000);
        // Preset 1 has a 1 MiB dictionary, the blocks hold 8 MiB.
        let xz = compress(&data, 8 * MB, Check::Crc64);
        assert!(decompress(xz.clone(), 4, 2 * MB).unwrap() == data);
        // The dictionary itself has to fit.
        assert!(decompress(xz, 4, MB / 2).is_err());
    }

    #[test]
    fn a_stream_without_block_sizes_is_decoded() {
        let data = data(5_000_001);
        assert!(decompress(compress_unsized(&data), 4, 256 * MB).unwrap() == data);
        assert!(decompress(compress_unsized(&[]), 4, 256 * MB)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn concatenated_streams_and_padding_are_decoded() {
        let data = data(2_000_000);
        let (a, b) = data.split_at(700_000);
        let mut xz = compress(a, 100_000, Check::Crc32);
        xz.extend([0; 8]);
        xz.extend(compress(b, 100_000, Check::Crc64));
        xz.extend(compress_unsized(a));
        let out = decompress(xz.clone(), 4, 256 * MB).unwrap();
        assert!(out == [a, b, a].concat());

        let mut trailing = compress(a, 100_000, Check::Crc64);
        trailing.extend(b"garbage that is not xz");
        assert!(decompress(trailing, 4, 256 * MB).is_err());
    }

    #[test]
    fn truncated_input_is_an_error() {
        let data = data(100_000);
        for xz in [
            compress(&data, 30_000, Check::Crc64),
            compress_unsized(&data),
        ] {
            for len in (0..xz.len()).step_by(97).chain(xz.len() - 40..xz.len()) {
                let result = decompress(xz[..len].to_vec(), 4, 256 * MB);
                assert!(result.is_err(), "{len} of {} bytes", xz.len());
            }
        }
    }

    #[test]
    fn corrupt_input_is_an_error() {
        let data = data(100_000);
        let xz = compress(&data, 30_000, Check::Crc64);
        // Every byte of the headers, index and footer, and a sample of the data.
        let positions = (0..64)
            .chain((64..xz.len() - 64).step_by(97))
            .chain(xz.len() - 64..xz.len());
        for at in positions {
            let mut bad = xz.clone();
            bad[at] ^= 0x10;
            assert!(decompress(bad, 4, 256 * MB).is_err(), "byte {at}");
        }
    }

    #[test]
    fn a_block_is_decoded_while_it_arrives() {
        let data = data(8_000_000);
        let xz = compress(&data, 4_000_000, Check::Crc64);
        // Everything but the end of the first block.
        let (tx, rx) = channel();
        tx.send(xz[..xz.len() / 2 - 300_000].to_vec()).unwrap();
        let mut reader = parallel_reader(ChunkReader::new(rx), 4, 256 * MB).unwrap();
        let mut out = vec![0; 1_000_000];
        reader.read_exact(&mut out).unwrap();
        assert!(out == data[..out.len()]);

        tx.send(xz[xz.len() / 2 - 300_000..].to_vec()).unwrap();
        drop(tx);
        reader.read_to_end(&mut out).unwrap();
        assert!(out == data);
    }

    #[test]
    fn dropping_the_reader_stops_the_threads() {
        struct Input {
            xz: Cursor<Vec<u8>>,
            _ended: Sender<()>,
        }
        impl Read for Input {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                self.xz.read(buf)
            }
        }
        let (_ended, ended) = channel();
        let xz = Cursor::new(compress(&data(8_000_000), 100_000, Check::Crc64));
        let mut reader = parallel_reader(Input { xz, _ended }, 2, 256 * MB).unwrap();
        reader.read_exact(&mut [0; 10]).unwrap();
        drop(reader);
        // The splitter drops its input, and with it the sender, when it ends.
        let timeout = std::time::Duration::from_secs(20);
        assert_eq!(
            ended.recv_timeout(timeout),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        );
    }
}
