//! Seekable WAV slices produced by librespot and consumed over loopback HTTP.
//!
//! The full logical WAV file is always `44 + duration_ms * 176.4` bytes,
//! rounded down to a whole stereo S16 frame.
//! A slice has an absolute byte offset in that logical file:
//!
//! - offset `0`: the temporary file starts with the 44-byte WAV header;
//! - offset `>= 44`: the temporary file contains PCM only and maps to
//!   `[offset, total)` of the logical file.
//!
//! Slices are sparse-sized on creation and filled sequentially. Readers wait for
//! the writer. The sink applies backpressure only while at least one HTTP reader
//! exists: the host's desktop localizer may download a whole track before opening
//! a player, and unconditional backpressure would deadlock after one window.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use librespot_playback::audio_backend::{Sink, SinkError, SinkResult};
use librespot_playback::convert::Converter;
use librespot_playback::decoder::AudioPacket;

const READ_WINDOW: u64 = 1 << 20;
const READ_CHUNK: u64 = 256 * 1024;

pub const SAMPLE_RATE: u32 = 44_100;
pub const CHANNELS: u16 = 2;
pub const BITS: u16 = 16;
/// 44_100 Hz × 2 channels × 16 bits.
pub const BYTES_PER_SECOND: u64 = SAMPLE_RATE as u64 * CHANNELS as u64 * (BITS / 8) as u64;
/// One interleaved stereo S16 frame.
pub const BYTES_PER_FRAME: u64 = CHANNELS as u64 * (BITS / 8) as u64;
pub const WAV_HEADER_BYTES: u64 = 44;

static STREAM_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Standard 44-byte PCM WAV header.
pub fn wav_header(data_len: u32) -> [u8; 44] {
    let mut header = [0u8; 44];
    header[0..4].copy_from_slice(b"RIFF");
    header[4..8].copy_from_slice(&(36 + data_len).to_le_bytes());
    header[8..12].copy_from_slice(b"WAVE");
    header[12..16].copy_from_slice(b"fmt ");
    header[16..20].copy_from_slice(&16u32.to_le_bytes());
    header[20..22].copy_from_slice(&1u16.to_le_bytes());
    header[22..24].copy_from_slice(&CHANNELS.to_le_bytes());
    header[24..28].copy_from_slice(&SAMPLE_RATE.to_le_bytes());
    let byte_rate = SAMPLE_RATE * CHANNELS as u32 * (BITS / 8) as u32;
    header[28..32].copy_from_slice(&byte_rate.to_le_bytes());
    let block_align = CHANNELS * (BITS / 8);
    header[32..34].copy_from_slice(&block_align.to_le_bytes());
    header[34..36].copy_from_slice(&BITS.to_le_bytes());
    header[36..40].copy_from_slice(b"data");
    header[40..44].copy_from_slice(&data_len.to_le_bytes());
    header
}

pub fn stream_total_bytes(duration_ms: i32) -> u64 {
    WAV_HEADER_BYTES + stream_data_bytes(duration_ms)
}

/// PCM payload length, rounded down to a whole frame so the WAV `data` chunk
/// never ends in a partial sample. `176` is a common but lossy approximation
/// of 176.4 bytes per millisecond at 44.1 kHz stereo S16.
pub fn stream_data_bytes(duration_ms: i32) -> u64 {
    let raw = (duration_ms.max(0) as u64).saturating_mul(BYTES_PER_SECOND) / 1000;
    raw - raw % BYTES_PER_FRAME
}

/// Align a byte seek to a PCM frame boundary.
pub fn align_pcm_offset(offset: u64, total: u64) -> u64 {
    if offset <= WAV_HEADER_BYTES {
        return 0;
    }
    let aligned =
        WAV_HEADER_BYTES + (offset - WAV_HEADER_BYTES) / BYTES_PER_FRAME * BYTES_PER_FRAME;
    aligned.min(total)
}

/// Map a logical WAV byte offset to the source track position in milliseconds.
pub fn pcm_position_ms(absolute_offset: u64) -> u32 {
    if absolute_offset <= WAV_HEADER_BYTES {
        return 0;
    }
    (absolute_offset - WAV_HEADER_BYTES)
        .saturating_mul(1000)
        .saturating_div(BYTES_PER_SECOND)
        .min(u32::MAX as u64) as u32
}

/// Map a source track position to the logical WAV byte offset that starts there.
pub fn pcm_offset_for_ms(position_ms: u32) -> u64 {
    if position_ms == 0 {
        0
    } else {
        WAV_HEADER_BYTES
            + (position_ms as u64)
                .saturating_mul(BYTES_PER_SECOND)
                .saturating_div(1000)
    }
}

#[derive(Debug)]
pub enum StreamReadError {
    Failed,
    OutOfRange { total: u64 },
}

impl std::fmt::Display for StreamReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed => write!(f, "audio stream failed"),
            Self::OutOfRange { total } => {
                write!(f, "range start beyond stream end ({total})")
            }
        }
    }
}

impl std::error::Error for StreamReadError {}

struct Progress {
    /// Absolute offset one past the last byte made readable.
    generated: u64,
    done: bool,
}

/// One track slice shared by the librespot sink and loopback HTTP readers.
pub struct TrackStream {
    pub(crate) path: PathBuf,
    /// Absolute byte offset represented by local file offset zero.
    absolute_start: u64,
    total: u64,
    state: Mutex<Progress>,
    cond: Condvar,
    failed: AtomicBool,
    next_reader: AtomicU64,
    readers: Mutex<HashMap<u64, u64>>,
    writer: Mutex<Option<File>>,
}

impl TrackStream {
    /// Create a slice starting at `absolute_start`. `duration_ms` is the full
    /// logical track duration, not the remaining duration.
    pub fn create(
        dir: &std::path::Path,
        track_id: &str,
        duration_ms: i32,
        absolute_start: u64,
    ) -> std::io::Result<Arc<Self>> {
        let total = stream_total_bytes(duration_ms);
        let absolute_start = align_pcm_offset(absolute_start, total);
        let local_total = total.saturating_sub(absolute_start);
        let serial = STREAM_COUNTER.fetch_add(1, Ordering::Relaxed);
        let safe_id = sanitize_file_component(track_id);
        let path = dir.join(format!(
            "cp_spotify_{safe_id}_{absolute_start}_{serial}.wav"
        ));
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        file.set_len(local_total)?;
        if absolute_start == 0 {
            let data_len = (total - WAV_HEADER_BYTES).min(u32::MAX as u64) as u32;
            file.write_all(&wav_header(data_len))?;
        }
        // The writer keeps the file cursor after the header. Count those bytes
        // as already generated so the sink cannot overrun the pre-sized file
        // and readers do not lag 44 bytes behind for the whole track.
        let generated = if absolute_start == 0 {
            WAV_HEADER_BYTES
        } else {
            absolute_start
        };
        Ok(Arc::new(Self {
            path,
            absolute_start,
            total,
            state: Mutex::new(Progress {
                generated,
                done: false,
            }),
            cond: Condvar::new(),
            failed: AtomicBool::new(false),
            next_reader: AtomicU64::new(1),
            readers: Mutex::new(HashMap::new()),
            writer: Mutex::new(Some(file)),
        }))
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn absolute_start(&self) -> u64 {
        self.absolute_start
    }

    /// Whether `absolute_offset` is inside this slice and its data is usable.
    pub fn covers(&self, absolute_offset: u64) -> bool {
        absolute_offset >= self.absolute_start
            && absolute_offset < self.total
            && !self.failed.load(Ordering::SeqCst)
    }

    pub fn generated(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generated
    }

    pub fn is_done(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).done
    }

    pub fn mark_failed(&self) {
        self.failed.store(true, Ordering::SeqCst);
        if let Ok(mut state) = self.state.lock() {
            state.done = true;
            self.cond.notify_all();
        }
        if let Ok(mut writer) = self.writer.lock() {
            writer.take();
        }
    }

    /// Abandon a slice that will not receive its remaining bytes.
    pub fn abort(&self) {
        self.mark_failed();
    }

    /// Mark the producer complete. The pre-sized sparse file already contains
    /// deterministic zero padding for any tail librespot did not write.
    pub fn finish(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.done {
            return;
        }
        if let Ok(mut writer) = self.writer.lock() {
            writer.take();
        }
        state.generated = self.total;
        state.done = true;
        self.cond.notify_all();
    }

    fn register_reader(self: &Arc<Self>, start: u64) -> ReaderGuard {
        let reader_id = self.next_reader.fetch_add(1, Ordering::Relaxed);
        self.readers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(reader_id, start);
        self.cond.notify_all();
        ReaderGuard {
            stream: self.clone(),
            reader_id,
        }
    }

    fn unregister_reader(&self, id: u64) {
        self.readers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        self.cond.notify_all();
    }

    fn advance_reader(&self, id: u64, position: u64) {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = readers.get_mut(&id) {
            if position > *current {
                *current = position;
            }
        }
    }

    fn slowest_reader(&self) -> Option<u64> {
        self.readers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .copied()
            .min()
    }

    fn wait_for_end(&self, end: u64) -> Result<u64, StreamReadError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.generated >= end {
                return Ok(end);
            }
            if self.failed.load(Ordering::SeqCst) {
                return Err(StreamReadError::Failed);
            }
            if state.done {
                return Err(StreamReadError::Failed);
            }
            state = self.cond.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Read the absolute range `[start, end)` as a sequential byte stream.
    pub fn read_sequential(
        self: Arc<Self>,
        start: u64,
        end: u64,
    ) -> impl futures_util::Stream<Item = Result<bytes::Bytes, StreamReadError>> {
        let start = start.max(self.absolute_start).min(self.total);
        let end = end.max(start).min(self.total);
        let guard = self.register_reader(start);
        futures_util::stream::unfold(
            (guard, self, start, end),
            |(guard, stream, position, end)| async move {
                if position >= end {
                    drop(guard);
                    return None;
                }
                let chunk_end = position.saturating_add(READ_CHUNK).min(end);
                match stream.wait_for_end(chunk_end) {
                    Ok(actual_end) => {
                        guard.advance(actual_end);
                        match read_local_range(&stream, position, actual_end).await {
                            Ok(data) => Some((Ok(data), (guard, stream, actual_end, end))),
                            Err(error) => Some((Err(error), (guard, stream, end, end))),
                        }
                    }
                    Err(error) => Some((Err(error), (guard, stream, end, end))),
                }
            },
        )
    }
}

impl Drop for TrackStream {
    fn drop(&mut self) {
        if let Ok(mut writer) = self.writer.lock() {
            writer.take();
        }
        if let Err(error) = std::fs::remove_file(&self.path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                log::debug!("remove temporary audio stream failed: {error}");
            }
        }
    }
}

/// Keeps a reader registered for as long as the HTTP body exists. Dropping the
/// body (client disconnect) therefore releases backpressure immediately.
struct ReaderGuard {
    stream: Arc<TrackStream>,
    reader_id: u64,
}

impl ReaderGuard {
    fn advance(&self, position: u64) {
        self.stream.advance_reader(self.reader_id, position);
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.stream.unregister_reader(self.reader_id);
    }
}

async fn read_local_range(
    stream: &TrackStream,
    start: u64,
    end: u64,
) -> Result<bytes::Bytes, StreamReadError> {
    let path = stream.path.clone();
    let absolute_start = stream.absolute_start;
    let local_start = start
        .checked_sub(absolute_start)
        .ok_or(StreamReadError::Failed)?;
    let length = end
        .checked_sub(start)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or(StreamReadError::Failed)?;
    tokio::task::spawn_blocking(move || {
        let mut file = File::open(&path).map_err(|_| StreamReadError::Failed)?;
        file.seek(SeekFrom::Start(local_start))
            .map_err(|_| StreamReadError::Failed)?;
        let mut buffer = vec![0u8; length];
        file.read_exact(&mut buffer)
            .map_err(|_| StreamReadError::Failed)?;
        Ok(bytes::Bytes::from(buffer))
    })
    .await
    .map_err(|_| StreamReadError::Failed)?
}

fn sanitize_file_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len().min(64));
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' {
            out.push(byte as char);
        } else {
            out.push('_');
        }
        if out.len() >= 64 {
            break;
        }
    }
    if out.is_empty() {
        "track".to_string()
    } else {
        out
    }
}

/// librespot playback thread → current track slice.
pub struct StreamSink {
    cell: Arc<std::sync::Mutex<Option<Arc<TrackStream>>>>,
}

impl StreamSink {
    pub fn new(cell: Arc<std::sync::Mutex<Option<Arc<TrackStream>>>>) -> Self {
        Self { cell }
    }
}

impl Sink for StreamSink {
    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        let samples = packet
            .samples()
            .map_err(|_| SinkError::OnWrite("raw packet in sink".into()))?;
        let s16: Vec<i16> = converter.f64_to_s16(samples);
        let mut bytes = Vec::with_capacity(s16.len() * 2);
        for sample in s16 {
            bytes.extend_from_slice(&sample.to_le_bytes());
        }

        let stream = match self.cell.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let Some(stream) = stream else {
            return Ok(());
        };

        {
            let mut state = stream.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                let slowest = stream.slowest_reader();
                let ahead = match slowest {
                    Some(consumed) => state
                        .generated
                        .saturating_add(bytes.len() as u64)
                        .saturating_sub(consumed),
                    None => 0,
                };
                if slowest.is_none()
                    || ahead <= READ_WINDOW
                    || state.done
                    || stream.failed.load(Ordering::SeqCst)
                {
                    break;
                }
                // Do not hold the state lock indefinitely. `finish()` and
                // `mark_failed()` need this lock to unblock a stalled reader,
                // including during an HTTP client that stopped consuming and
                // during provider close.
                state = stream
                    .cond
                    .wait_timeout(state, Duration::from_millis(50))
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }

        let mut state = stream.state.lock().unwrap_or_else(|e| e.into_inner());
        let remaining = stream.total.saturating_sub(state.generated);
        let write_len = bytes.len().min(remaining as usize);
        if write_len == 0 {
            return Ok(());
        }
        let mut writer = stream.writer.lock().unwrap_or_else(|e| e.into_inner());
        let write_result = writer
            .as_mut()
            .map(|file| file.write_all(&bytes[..write_len]))
            .transpose();
        match write_result {
            Ok(Some(())) => {
                state.generated = state
                    .generated
                    .saturating_add(write_len as u64)
                    .min(stream.total);
                drop(writer);
                drop(state);
                stream.cond.notify_all();
            }
            Ok(None) => {}
            Err(error) => {
                drop(writer);
                drop(state);
                log::warn!("writing temporary audio stream failed: {error}");
                stream.mark_failed();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wav_header_layout() {
        let header = wav_header(176_400);
        assert_eq!(&header[0..4], b"RIFF");
        assert_eq!(&header[8..12], b"WAVE");
        assert_eq!(&header[12..16], b"fmt ");
        assert_eq!(u32::from_le_bytes(header[16..20].try_into().unwrap()), 16);
        assert_eq!(u16::from_le_bytes(header[20..22].try_into().unwrap()), 1);
        assert_eq!(
            u16::from_le_bytes(header[22..24].try_into().unwrap()),
            CHANNELS
        );
        assert_eq!(
            u32::from_le_bytes(header[24..28].try_into().unwrap()),
            SAMPLE_RATE
        );
        assert_eq!(
            u32::from_le_bytes(header[28..32].try_into().unwrap()),
            176_400
        );
        assert_eq!(u16::from_le_bytes(header[32..34].try_into().unwrap()), 4);
        assert_eq!(u16::from_le_bytes(header[34..36].try_into().unwrap()), 16);
        assert_eq!(&header[36..40], b"data");
        assert_eq!(
            u32::from_le_bytes(header[40..44].try_into().unwrap()),
            176_400
        );
        assert_eq!(
            u32::from_le_bytes(header[4..8].try_into().unwrap()),
            36 + 176_400
        );
    }

    #[test]
    fn total_and_alignment_math() {
        assert_eq!(stream_total_bytes(0), 44);
        assert_eq!(stream_total_bytes(1000), 44 + BYTES_PER_SECOND);
        assert_eq!(stream_total_bytes(1), 44 + 176);
        assert_eq!(stream_total_bytes(333), 44 + 58_740);
        assert_eq!(stream_total_bytes(-5), 44);
        assert_eq!(align_pcm_offset(0, 1000), 0);
        assert_eq!(align_pcm_offset(43, 1000), 0);
        assert_eq!(align_pcm_offset(45, 1000), 44);
        assert_eq!(align_pcm_offset(47, 1000), 44);
        assert_eq!(align_pcm_offset(48, 1000), 48);
        assert_eq!(align_pcm_offset(2000, 1000), 1000);
        assert_eq!(pcm_position_ms(0), 0);
        assert_eq!(pcm_position_ms(44), 0);
        assert_eq!(pcm_position_ms(44 + BYTES_PER_SECOND), 1000);
        assert_eq!(pcm_offset_for_ms(0), 0);
        assert_eq!(pcm_offset_for_ms(1000), 44 + BYTES_PER_SECOND);
    }

    #[test]
    fn start_slice_counts_the_wav_header_as_generated() {
        let dir = tempfile::tempdir().unwrap();
        let stream = TrackStream::create(dir.path(), "track", 3000, 0).unwrap();
        assert_eq!(stream.absolute_start(), 0);
        assert_eq!(stream.generated(), WAV_HEADER_BYTES);
        assert_eq!(stream.total(), 44 + 3 * BYTES_PER_SECOND);

        let offset = WAV_HEADER_BYTES + 2 * BYTES_PER_SECOND;
        let sliced = TrackStream::create(dir.path(), "track", 3000, offset).unwrap();
        assert_eq!(sliced.absolute_start(), offset);
        assert_eq!(sliced.generated(), offset);
    }
}
