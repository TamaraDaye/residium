#![allow(unused)]

use crate::errors::StorageError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, PoisonError, RwLock};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

pub const RECORD_HEADER_LEN: usize = 42;
pub const FORMAT_VERSION: u8 = 1;

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordType {
    Chunk = 1,
    Manifest = 2,
    Tombstone = 3,
}

#[derive(Clone, Copy, Debug)]
pub enum Entry {
    Tomb(Tombstone),
    Live { ptr: DiskPointer, version: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordHeader {
    pub version: u8,
    pub record_type: RecordType,
    pub payload_len: u64,
    pub hash: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct ChunkKey {
    pub hash: [u8; 32],
    pub length: usize,
}


impl ChunkKey {
    pub fn new(bytes: &Bytes) -> Self {
        let hash = blake3::hash(bytes).as_bytes().to_owned();
        Self {
            hash, 
            length: bytes.len()
        }
    }
}

pub struct Chunk {
    pub key: ChunkKey,
    pub data: Bytes,
}


impl Chunk {
    pub fn new(data: Bytes) -> Self {
        Self {
            key: ChunkKey::new(&data), 
            data
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
pub struct ObjectKey(pub String);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub key: ObjectKey,
    pub chunks: Vec<ChunkKey>,
    pub content_type: Option<String>,
    pub object_size: u64,
    pub checksum: [u8; 32],
    pub created_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub content_type: String, 
    pub size: u64,
    pub checksum: [u8; 32], 
    pub created_at: u64
}

#[derive(Clone, Debug, Serialize, Deserialize, Copy)]
pub struct Tombstone {
    pub segment_id: u32,
    pub deleted_at: u64,
    version: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TombstoneRecord {
    pub key: ObjectKey,
    pub tombstone: Tombstone,
}

#[derive(Clone, Copy, Debug)]
pub struct DiskPointer {
    pub writer_id: u32,
    pub segment_id: u32,
    pub offset: u64,
    pub record_size: u64,
}

pub struct PackFile<F: AsyncWrite + Unpin> {
    pub pack: F,
    pub writer_id: u32,
    pub segment_id: u32,
    pub offset: u64,
}

impl<F: AsyncWrite + Unpin> PackFile<F> {
    pub fn new(pack: F, writer_id: u32) -> Self {
        Self {
            pack,
            writer_id,
            segment_id: 0,
            offset: 0,
        }
    }

    pub async fn write_record(
        &mut self,
        header: &RecordHeader,
        payload: &[u8],
    ) -> Result<DiskPointer, StorageError> {
        let start_offset = self.offset;
        let record_size = (RECORD_HEADER_LEN + payload.len()) as u64;

        self.pack.write_all(&header.encode()).await?;
        self.pack.write_all(payload).await?;
        self.offset += record_size;

        Ok(DiskPointer {
            writer_id: self.writer_id,
            segment_id: self.segment_id,
            offset: start_offset,
            record_size,
        })
    }

    pub fn reset_segment(&mut self, next_pack: F, next_segment_id: u32) {
        self.pack = next_pack;
        self.segment_id = next_segment_id;
        self.offset = 0;
    }
}

#[derive(Clone, Default)]
pub struct ChunkIndex(Arc<RwLock<HashMap<ChunkKey, DiskPointer>>>);

impl ChunkIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &ChunkKey) -> Option<DiskPointer> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .copied()
    }

    pub fn contains(&self, key: &ChunkKey) -> bool {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(key)
    }

    pub(crate) fn insert(&self, key: ChunkKey, ptr: DiskPointer) {
        self.0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, ptr);
    }
}

#[derive(Clone, Default)]
pub struct ObjectIndex(Arc<RwLock<BTreeMap<ObjectKey, Entry>>>);

impl ObjectIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &ObjectKey) -> Option<Entry> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .copied()
    }

    // pub fn list_prefix(&self, prefix: &str, limit: usize) -> Vec<ObjectKey> {
    //     let start = ObjectKey::new(prefix);
    //     self.0
    //         .read()
    //         .unwrap_or_else(PoisonError::into_inner)
    //         .range(start..)
    //         .take_while(|(k, _)| k.as_str().starts_with(prefix))
    //         .take(limit)
    //         .map(|(k, _)| k.clone())
    //         .collect()
    // }

    pub(crate) fn insert(&self, key: ObjectKey, entry: Entry) {
        self.0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, entry);
    }

    pub(crate) fn remove(&self, key: &ObjectKey) -> Option<Entry> {
        self.0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key)
    }
}
