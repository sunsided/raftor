//! Frames: a clean end only between frames, and no frame past the limit.

use raftor_transport::MAX_FRAME;
use raftor_transport::read_frame;
use raftor_transport::write_frame;

/// A frame written is read back, and the stream then ends cleanly.
#[tokio::test]
async fn frames_round_trip_and_end_cleanly() {
    let mut bytes = Vec::new();
    write_frame(&mut bytes, b"hello").await.unwrap();

    let mut stream = bytes.as_slice();
    assert_eq!(
        read_frame(&mut stream).await.unwrap(),
        Some(b"hello".to_vec())
    );
    assert_eq!(read_frame(&mut stream).await.unwrap(), None);
}

/// A stream that ends inside the length prefix is an error, not a clean end.
#[tokio::test]
async fn an_end_inside_the_length_is_an_error() {
    let mut stream: &[u8] = &[0, 0];
    let error = read_frame(&mut stream).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
}

/// A length past [`MAX_FRAME`] is refused before anything is allocated.
#[tokio::test]
async fn an_oversized_length_is_refused() {
    let len = u32::try_from(MAX_FRAME + 1).unwrap().to_be_bytes();
    let mut stream: &[u8] = &len;
    let error = read_frame(&mut stream).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
}

/// A stream that ends inside a frame's body is an error, though the length is allowed.
#[tokio::test]
async fn an_end_inside_the_body_is_an_error() {
    let mut bytes = u32::try_from(MAX_FRAME).unwrap().to_be_bytes().to_vec();
    bytes.extend_from_slice(b"short");
    let mut stream = bytes.as_slice();
    let error = read_frame(&mut stream).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
}
