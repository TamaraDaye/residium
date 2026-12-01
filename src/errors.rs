#![allow(unused)]
use std::io;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] postcard::Error),

    #[error("Object not found")]
    NotFound,

    #[error("corrupted record on disk")]
    CorruptedData(Box<CorruptionInfo>),

    #[error("invalid or truncated record header")]
    InvalidRecord,

    #[error("writer actor channel closed")]
    WriterClosed,

    #[error("no storage writers configured")]
    NoWriters,
}

#[derive(Debug)]
pub struct CorruptionInfo {
    pub expected: [u8; 32],
    pub actual: [u8; 32],
    pub segment_id: u32,
    pub offset: u64,
}
