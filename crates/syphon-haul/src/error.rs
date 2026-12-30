use thiserror::Error;

/// Typed operational error distinguishing actual remote 404/corruption from transient
/// transport failures and local filesystem errors.
#[derive(Debug, Error)]
pub enum HaulError {
    /// Remote `syphon-windowd` returned HTTP 404 for `GET /piece/{piece}` (slot no longer Ready).
    #[error("[{box_name}] piece {piece} no longer ready (HTTP 404)")]
    PieceNotFound { box_name: String, piece: u32 },

    /// Downloaded payload failed local SHA-1 (or exact piece length) verification against `.torrent`.
    #[error("piece {piece} SHA-1 mismatch: got {actual}, expected {expected}")]
    Sha1Mismatch {
        piece: u32,
        expected: String,
        actual: String,
    },

    /// Remote box or proxy returned a non-success HTTP status code (other than 404 on piece fetch).
    #[error("[{box_name}] {op} returned HTTP {status}{}", format_body_suffix(body))]
    HttpStatus {
        box_name: String,
        op: String,
        status: u16,
        body: String,
    },

    /// Network/proxy connection failure, stream error, chunk stall timeout, or malformed wire payload.
    #[error("[{box_name}] {op} transport error: {detail}")]
    Transport {
        box_name: String,
        op: String,
        detail: String,
    },

    /// Local disk open/preallocate/pwrite/fsync or state journal persistence failure.
    #[error("local disk error{}: {detail}", format_piece_suffix(*piece))]
    LocalDisk {
        piece: Option<u32>,
        detail: String,
        #[source]
        source: Option<std::io::Error>,
    },
}

impl HaulError {
    pub fn local_io(piece: Option<u32>, detail: impl Into<String>, err: std::io::Error) -> Self {
        Self::LocalDisk {
            piece,
            detail: detail.into(),
            source: Some(err),
        }
    }

    pub fn local_msg(piece: Option<u32>, detail: impl Into<String>) -> Self {
        Self::LocalDisk {
            piece,
            detail: detail.into(),
            source: None,
        }
    }
}

fn format_body_suffix(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        format!(": {trimmed}")
    }
}

fn format_piece_suffix(piece: Option<u32>) -> String {
    match piece {
        Some(p) => format!(" on piece {p}"),
        None => String::new(),
    }
}
