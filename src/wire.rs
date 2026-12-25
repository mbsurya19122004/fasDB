//! MongoDB wire protocol framing.
//!
//! Every message starts with a 16-byte header (all little-endian):
//!
//! ```text
//! | messageLength i32 | requestID i32 | responseTo i32 | opCode i32 |
//! ```
//!
//! We only *understand* OP_MSG (2013). Everything else is forwarded as opaque bytes.

use std::io;

use bson::RawDocument;
use tokio::io::{AsyncRead, AsyncReadExt};

pub const HEADER_LEN: usize = 16;
pub const OP_COMPRESSED: i32 = 2012;
pub const OP_MSG: i32 = 2013;

/// OP_MSG flag bits.
pub const FLAG_CHECKSUM_PRESENT: u32 = 1 << 0;
pub const FLAG_MORE_TO_COME: u32 = 1 << 1;

/// MongoDB's maximum message size is 48 MB; allow some headroom.
const MAX_MESSAGE_LEN: usize = 64 * 1024 * 1024;

/// Read one complete wire message (header + body) into a single buffer.
/// Returns `Ok(None)` on a clean EOF between messages.
pub async fn read_message<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut len_bytes = [0u8; 4];
    match reader.read_exact(&mut len_bytes).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    let len = i32::from_le_bytes(len_bytes);
    if len < HEADER_LEN as i32 || len as usize > MAX_MESSAGE_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid wire message length: {len}"),
        ));
    }

    let mut buf = vec![0u8; len as usize];
    buf[..4].copy_from_slice(&len_bytes);
    reader.read_exact(&mut buf[4..]).await?;
    Ok(Some(buf))
}

fn read_i32(buf: &[u8], at: usize) -> i32 {
    i32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]])
}

pub fn request_id(msg: &[u8]) -> i32 {
    read_i32(msg, 4)
}

pub fn response_to(msg: &[u8]) -> i32 {
    read_i32(msg, 8)
}

pub fn op_code(msg: &[u8]) -> i32 {
    read_i32(msg, 12)
}

/// Rewrite the `responseTo` field so a cached reply answers a *different* request.
pub fn set_response_to(msg: &mut [u8], id: i32) {
    msg[8..12].copy_from_slice(&id.to_le_bytes());
}

/// A parsed OP_MSG: its flag bits and the command/reply body document.
pub struct OpMsg<'a> {
    pub flags: u32,
    pub body: &'a RawDocument,
}

/// Parse an OP_MSG, returning the kind-0 body section.
///
/// Layout after the header: `flagBits u32`, then sections, then an optional CRC32 checksum.
///   kind 0: one BSON document (the body)
///   kind 1: `size i32`, `identifier cstring`, then a sequence of BSON documents
pub fn parse_op_msg(msg: &[u8]) -> Option<OpMsg<'_>> {
    if msg.len() < HEADER_LEN + 4 + 1 || op_code(msg) != OP_MSG {
        return None;
    }

    let flags = u32::from_le_bytes([msg[16], msg[17], msg[18], msg[19]]);
    let mut end = msg.len();
    if flags & FLAG_CHECKSUM_PRESENT != 0 {
        end = end.checked_sub(4)?;
    }

    let mut pos = HEADER_LEN + 4;
    let mut body = None;

    while pos < end {
        let kind = msg[pos];
        pos += 1;
        if pos + 4 > end {
            return None;
        }
        let size = read_i32(msg, pos);
        if size < 4 {
            return None;
        }
        let size = size as usize;
        let section_end = pos.checked_add(size)?;
        if section_end > end {
            return None;
        }

        match kind {
            0 => body = Some(RawDocument::from_bytes(&msg[pos..section_end]).ok()?),
            1 => {} // document sequence (insert/update/delete payloads): skip
            _ => return None,
        }
        pos = section_end;
    }

    Some(OpMsg { flags, body: body? })
}
