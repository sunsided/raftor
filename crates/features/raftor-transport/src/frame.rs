//! Length-delimited frames: a big-endian `u32` length, then that many bytes.

use std::io;

use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt as _;

/// The largest frame either side accepts: 16 MiB. A longer length means a broken or
/// hostile peer, and the connection ends rather than allocate it.
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

/// Write `bytes` as one frame and flush it.
///
/// # Errors
///
/// Fails when `bytes` exceed [`MAX_FRAME`] or the stream fails.
pub async fn write_frame<W: AsyncWrite + Unpin>(stream: &mut W, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|_| bytes.len() <= MAX_FRAME)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "frame too long"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// Read one frame; `None` when the stream ended cleanly between frames.
///
/// # Errors
///
/// Fails when the stream fails, ends inside a frame, or announces a frame longer than
/// [`MAX_FRAME`].
pub async fn read_frame<R: AsyncRead + Unpin>(stream: &mut R) -> io::Result<Option<Vec<u8>>> {
    // Only an end before the first byte is clean; inside the length it is an error.
    let mut len = [0; 4];
    let Some((first, rest)) = len.split_first_mut() else {
        return Ok(None);
    };
    match stream.read_exact(std::slice::from_mut(first)).await {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    stream.read_exact(rest).await?;

    let len = u32::from_be_bytes(len);
    if usize::try_from(len).map_or(true, |len| len > MAX_FRAME) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame too long"));
    }
    // Grows with the bytes that arrive, so a length alone reserves no memory.
    let mut bytes = Vec::new();
    (&mut *stream)
        .take(u64::from(len))
        .read_to_end(&mut bytes)
        .await?;
    if u64::try_from(bytes.len()) != Ok(u64::from(len)) {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }

    Ok(Some(bytes))
}
