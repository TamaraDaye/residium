#![allow(unused)]

use crate::errors::StorageError;
use blake3;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter};
use postcard;
use std::path::{Path, PathBuf};
use crate::errors::CorruptionInfo;
use tokio::fs::{File, OpenOptions};


pub const RECORD_HEADER_LEN: usize = 42;
pub const FORMAT_VERSION: u8 = 1;
pub const PACK_WRITE_BUFFER: usize =  4 << 20; // 4MIB
pub const SEGMENT_SIZE: usize = 512 << 20; //512mb per chunk file

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordType {
    Chunk = 1,
    Manifest = 2,
    Tombstone = 3,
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

fn verify_manifest(
    header: &RecordHeader,
    payload: &[u8],
) -> Result<Manifest, StorageError> {
    if header.record_type != RecordType::Manifest {
        return Err(StorageError::InvalidRecord);
    }

    if header.payload_len != payload.len() as u64 {
        return Err(StorageError::InvalidRecord);
    }

    let actual = *blake3::hash(payload).as_bytes();

    if actual != header.hash {
        return Err(StorageError::CorruptedData(
            Box::new(CorruptionInfo {
                expected: header.hash,
                actual,
                segment_id: 0, // Supply actual segment ID.
                offset: 0,     // Supply actual record offset.
            })
        ));
    }

    Manifest::deserialize(payload)
}

impl RecordHeader {
    pub fn new(record_type: RecordType, payload: &[u8]) -> Result<Self, StorageError> {
        let payload_len = u64::try_from(payload.len()).map_err(|_| StorageError::InvalidData)?;

        Ok(Self {
            version: FORMAT_VERSION,
            record_type,
            payload_len,
            hash: *blake3::hash(payload).as_bytes(),
        })
    }

    pub fn encode(&self) -> [u8; RECORD_HEADER_LEN] {
        let mut header = [0u8; RECORD_HEADER_LEN];

        header[0] = self.version;
        header[1] = self.record_type as u8;

        header[2..10].copy_from_slice(&self.payload_len.to_le_bytes());
        header[10..42].copy_from_slice(&self.hash);

        header
    }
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
            length: bytes.len(),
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
            data,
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

impl Manifest {
    pub fn serialize(&self) -> Result<Vec<u8>, StorageError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn deserialize(payload: &[u8]) -> Result<Self, StorageError> {
        Ok(postcard::from_bytes(payload)?)
    }

    pub fn encode_record(
        &self,
    ) -> Result<(RecordHeader, Vec<u8>), StorageError> {
        let payload = self.serialize()?;

        let header = RecordHeader::new(
            RecordType::Manifest,
            &payload,
        )?;

        Ok((header, payload))
    }
}


#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub content_type: String,
    pub object_size: u64,
    pub checksum: [u8; 32],
    pub created_at: u64,
}

pub struct ManifestBuilder {
    key: ObjectKey,
    content_type: Option<String>,
    hasher: blake3::Hasher,
    chunks: Vec<ChunkKey>,
    object_size: u64,
}

impl ManifestBuilder {
    pub fn new(key: ObjectKey, content_type: Option<String>) -> Self {
        Self {
            key,
            content_type,
            hasher: blake3::Hasher::new(),
            chunks: Vec::new(),
            object_size: 0,
        }
    }

    pub fn push(&mut self, chunk: &Chunk) -> Result<(), StorageError> {
        self.object_size = self
            .object_size
            .checked_add(chunk.data.len() as u64)
            .ok_or(StorageError::InvalidData)?;

        self.hasher.update(&chunk.data);
        self.chunks.push(chunk.key);

        Ok(())
    }
    pub fn finalize(self) -> Manifest {
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        Manifest {
            key: self.key,
            chunks: self.chunks,
            content_type: self.content_type,
            object_size: self.object_size,
            checksum: *self.hasher.finalize().as_bytes(),
            created_at,
        }
    }
}

pub trait PackFile: Sized {
    async fn sync(&mut self) -> Result<(), StorageError> ;
    async fn write_record(&mut self, header: &RecordHeader, payload: &[u8]) -> Result<DiskPointer, StorageError>;
    async fn rotate_segment(&mut self, next_segment_id: u32) -> Result<(), StorageError>;
    fn offset(&self) -> u64;
}

pub struct DiskPackFile {
    file: BufWriter<File>,
    dir: PathBuf,
    prefix: String,
    writer_id: u32,
    segment_id: u32,
    offset: u64,
}

impl DiskPackFile {
    pub async fn open(
        dir: PathBuf,
        prefix: &str,
        writer_id: u32,
        segment_id: u32,
    ) -> Result<Self, StorageError> {
        let (file, offset) = Self::open_file(&dir, &prefix, writer_id, segment_id).await?;

        Ok(Self {
            file: BufWriter::with_capacity(PACK_WRITE_BUFFER, file),
            dir,
            prefix: prefix.to_owned(),
            writer_id,
            segment_id,
            offset,
        })
    }

    async fn open_file(
        dir: &Path,
        prefix: &str,
        writer_id: u32,
        segment_id: u32,
    ) -> Result<(File, u64), StorageError> {
        let path = dir.join(format!("{prefix}-{writer_id:02}-{segment_id:06}.pack"));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .await?;
        let offset = file.metadata().await?.len();
        Ok((file, offset))
    }
}

impl PackFile for DiskPackFile {
    fn offset(&self) -> u64 {
        self.offset
    }

    async fn write_record(
        &mut self,
        header: &RecordHeader,
        payload: &[u8],
    ) -> Result<DiskPointer, StorageError> {
        let start_offset = self.offset;
        let record_size = (RECORD_HEADER_LEN + payload.len()) as u64;

        self.file.write_all(&header.encode()).await?;
        self.file.write_all(payload).await?;
        self.offset += record_size;

        Ok(DiskPointer {
            writer_id: self.writer_id,
            segment_id: self.segment_id,
            offset: start_offset,
            record_size,
        })
    }

    async fn sync(&mut self) -> Result<(), StorageError> {
        self.file.flush().await?;
        self.file.get_ref().sync_data().await?;
        Ok(())
    }

    async fn rotate_segment(&mut self, next_segment_id: u32) -> Result<(), StorageError> {
        self.sync().await?;
        let (file, offset) =
            Self::open_file(&self.dir, &self.prefix, self.writer_id, next_segment_id).await?;
        self.file = BufWriter::with_capacity(PACK_WRITE_BUFFER, file);
        self.segment_id = next_segment_id;
        self.offset = offset;
        Ok(())
    }
}

pub struct MemoryPackFile {
    buf: Vec<u8>,
    writer_id: u32,
    segment_id: u32,
}

impl MemoryPackFile {
    pub fn new(writer_id: u32) -> Self {
        Self {
            buf: Vec::new(),
            writer_id,
            segment_id: 0,
        }
    }
}

impl PackFile for MemoryPackFile {
    fn offset(&self) -> u64 {
        self.buf.len() as u64
    }

    async fn write_record(
        &mut self,
        header: &RecordHeader,
        payload: &[u8],
    ) -> Result<DiskPointer, StorageError> {
        let start_offset = self.offset();
        let record_size = (RECORD_HEADER_LEN + payload.len()) as u64;

        self.buf.extend_from_slice(&header.encode());
        self.buf.extend_from_slice(payload);

        Ok(DiskPointer {
            writer_id: self.writer_id,
            segment_id: self.segment_id,
            offset: start_offset,
            record_size,
        })
    }

    async fn sync(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    async fn rotate_segment(&mut self, next_segment_id: u32) -> Result<(), StorageError> {
        self.buf.clear();
        self.segment_id = next_segment_id;
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct ChunkIndex(HashMap<ChunkKey, DiskPointer>);

impl ChunkIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &ChunkKey) -> Option<&DiskPointer> {
        self.0
            .get(key)
    }

    pub fn contains(&self, key: &ChunkKey) -> bool {
        self.0
            .contains_key(key)
    }

    pub(crate) fn insert(&mut self, key: ChunkKey, ptr: DiskPointer) {
        self.0
            .insert(key, ptr);
    }
}


#[derive(Debug, Clone, Default)]
pub struct ObjectIndex(BTreeMap<ObjectKey, Entry>); 

impl ObjectIndex {

    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &ObjectKey) -> Option<&Entry > {
        self.0.get(key)
    }

    pub(crate) fn insert(&mut self, key: ObjectKey, entry: Entry) {
        self.0
            .insert(key, entry);
    }

    pub(crate) fn remove(&mut self, key: &ObjectKey) -> Option<Entry> {
        self.0
            .remove(key)
    }
}
