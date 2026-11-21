//! Length-prefixed postcard control framing.

use crate::{Error, NetBenchReceiveStream, NetBenchSendStream, Result};

use super::ControlMessage;

/// Maximum encoded postcard payload, excluding the four-byte prefix.
pub const MAX_CONTROL_MESSAGE_SIZE: usize = 64 * 1024;

/// Encodes a control message as `u32 big-endian length || postcard payload`.
///
/// # Errors
///
/// Returns [`crate::Error::ControlMessageTooLarge`] when the encoded payload exceeds 64 KiB,
/// or [`crate::Error::Codec`] when postcard cannot serialize the value.
pub fn encode_control(message: &ControlMessage) -> Result<Vec<u8>> {
    let mut payload = postcard::to_allocvec(message)?;
    match message {
        ControlMessage::ServerHello {
            continuous_throughput: true,
            ..
        } => payload.push(1),
        ControlMessage::StartDownload {
            warmup_ms: Some(warmup),
            ..
        }
        | ControlMessage::StartUpload {
            warmup_ms: Some(warmup),
            ..
        } => {
            payload.extend(postcard::to_allocvec(warmup)?);
        }
        _ => {}
    }
    if payload.len() > MAX_CONTROL_MESSAGE_SIZE {
        return Err(Error::ControlMessageTooLarge {
            actual: payload.len(),
            maximum: MAX_CONTROL_MESSAGE_SIZE,
        });
    }

    let length = u32::try_from(payload.len()).map_err(|_| Error::ControlMessageTooLarge {
        actual: payload.len(),
        maximum: MAX_CONTROL_MESSAGE_SIZE,
    })?;
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Decodes exactly one complete length-prefixed control frame.
///
/// # Errors
///
/// Returns an I/O error for an incomplete or inconsistent frame,
/// [`crate::Error::ControlMessageTooLarge`] for an oversized declaration,
/// or [`crate::Error::Codec`] when postcard cannot decode the payload.
#[cfg(test)]
fn decode_control(frame: &[u8]) -> Result<ControlMessage> {
    if frame.len() < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "missing control frame length",
        )
        .into());
    }

    let length_bytes: [u8; 4] = frame[..4].try_into().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "missing control frame length",
        )
    })?;
    let declared = u32::from_be_bytes(length_bytes) as usize;
    if declared > MAX_CONTROL_MESSAGE_SIZE {
        return Err(Error::ControlMessageTooLarge {
            actual: declared,
            maximum: MAX_CONTROL_MESSAGE_SIZE,
        });
    }
    if frame.len() != declared + 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "control frame length does not match payload",
        )
        .into());
    }
    decode_payload(&frame[4..])
}

/// Writes one length-prefixed message to a host-routed control stream.
///
/// # Errors
///
/// Returns a codec, size-limit, or host stream error.
pub async fn write_control(
    send: &mut dyn NetBenchSendStream,
    message: &ControlMessage,
) -> Result<()> {
    let frame = encode_control(message)?;
    send.write_all(&frame).await
}

/// Reads one length-prefixed message from a host-routed control stream.
///
/// # Errors
///
/// Returns a size-limit, codec, unexpected EOF, or host stream error.
pub async fn read_control(recv: &mut dyn NetBenchReceiveStream) -> Result<ControlMessage> {
    let mut length = [0_u8; 4];
    recv.read_exact(&mut length).await?;
    let declared = u32::from_be_bytes(length) as usize;
    if declared > MAX_CONTROL_MESSAGE_SIZE {
        return Err(Error::ControlMessageTooLarge {
            actual: declared,
            maximum: MAX_CONTROL_MESSAGE_SIZE,
        });
    }
    let mut payload = vec![0_u8; declared];
    recv.read_exact(&mut payload).await?;
    decode_payload(&payload)
}

fn decode_payload(payload: &[u8]) -> Result<ControlMessage> {
    let (mut message, extension) = postcard::take_from_bytes::<ControlMessage>(payload)?;
    if extension.is_empty() {
        return Ok(message);
    }
    match &mut message {
        ControlMessage::ServerHello {
            continuous_throughput,
            ..
        } if extension == [1] => {
            *continuous_throughput = true;
        }
        ControlMessage::StartDownload { warmup_ms, .. }
        | ControlMessage::StartUpload { warmup_ms, .. } => {
            let (warmup, remaining) = postcard::take_from_bytes(extension)?;
            if !remaining.is_empty() {
                return Err(Error::Protocol(
                    "invalid throughput window extension".to_owned(),
                ));
            }
            *warmup_ms = Some(warmup);
        }
        _ => {
            return Err(Error::Protocol(
                "unexpected control frame extension".to_owned(),
            ));
        }
    }
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Capabilities;

    #[test]
    fn control_frame_round_trip() {
        let message = ControlMessage::ClientHello {
            protocol_versions: vec![1],
            capabilities: Capabilities {
                datagram_probes: true,
                loaded_latency: true,
                path_stats: true,
            },
        };
        let frame = encode_control(&message).unwrap();
        assert_eq!(decode_control(&frame).unwrap(), message);
    }

    #[test]
    fn upload_readiness_round_trip() {
        let message = ControlMessage::TestReady { test_id: 42 };
        let frame = encode_control(&message).unwrap();
        assert_eq!(decode_control(&frame).unwrap(), message);
    }

    #[test]
    fn rejects_declared_oversize_before_decode() {
        let oversized = u32::try_from(MAX_CONTROL_MESSAGE_SIZE + 1).unwrap();
        let mut frame = Vec::from(oversized.to_be_bytes());
        frame.resize(4, 0);
        assert!(matches!(
            decode_control(&frame),
            Err(Error::ControlMessageTooLarge { .. })
        ));
    }
    #[test]
    fn throughput_capability_and_window_are_explicit_extensions() {
        for continuous_throughput in [false, true] {
            let hello = ControlMessage::ServerHello {
                selected_version: 1,
                limits: crate::wire::ServerLimits {
                    test_duration_ms: 30_000,
                    parallel_streams: 4,
                    chunk_size: 65_536,
                },
                capabilities: Capabilities::default(),
                continuous_throughput,
            };
            assert_eq!(
                decode_control(&encode_control(&hello).unwrap()).unwrap(),
                hello
            );
        }
        for warmup_ms in [None, Some(0), Some(2000)] {
            let phase = ControlMessage::StartUpload {
                test_id: 42,
                duration_ms: 5000,
                streams: 4,
                chunk_size: 65_536,
                warmup_ms,
            };
            assert_eq!(
                decode_control(&encode_control(&phase).unwrap()).unwrap(),
                phase
            );
        }
    }
}
