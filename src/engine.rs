#![allow(unused)]
use crate::chunker::Chunker;
use crate::errors::StorageError;
use crate::storage::{Chunk, ChunkKey, DiskPointer, ObjectKey, ObjectMeta, Tombstone};
use crate::writer::{ChunkCommand, ChunkWriter, ManifestCommand, ObjectWriter, WriterRole};

use std::io::Error;
use std::{
    io,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{mpsc, oneshot},
    try_join,
};

//TODO: seperate object writer from chunk writer with queue for object manifests and introduce proper replies

const CHUNK_QUEUE_CAPACITY: usize = 5;

pub enum HashType {
    Object,
    Chunk,
}

pub struct UploadSession {}

pub struct ObjectUpload<R> {
    pub key: ObjectKey,
    pub body: R,
    pub content_type: Option<String>,
    pub expected_size: Option<u64>,
}

pub struct Engine {
    chunk_writers: Vec<WriteHandle<ChunkWriter>>,
    manifest_writers: Vec<WriteHandle<ObjectWriter>>,
}

async fn chunk<R: AsyncRead + Unpin>(
    size: Option<u64>,
    mut body: R,
    chunker: &mut Chunker,
) -> Result<(), StorageError> {
    if let Some(size) = size {
        let mut bounded_body = (&mut body).take(size);
        chunker.chunk(&mut bounded_body).await;
        if bounded_body.limit() != 0 {
            return Err(StorageError::SizeMismatch);
        }
        Ok(())
    } else {
        chunker.chunk(&mut body).await
    }
}

impl Engine {
    pub async fn store_object<R>(&self, upload: ObjectUpload<R>) -> Result<(), StorageError>
    where
        R: AsyncRead + Unpin,
    {
        if self.chunk_writers.is_empty() || self.manifest_writers.is_empty() {
            return Err(StorageError::NoWriters);
        }

        let ObjectUpload {
            key,
            expected_size,
            content_type,
            mut body,
        } = upload;

        let (tx, mut rx) = mpsc::channel(CHUNK_QUEUE_CAPACITY);
        let mut chunker = Chunker::new(tx);

        let chunking = async move {};

        let writing = async {
            let mut chunk_keys = Vec::new();
            let mut object_size = 0u64;
            let mut checksum = blake3::Hasher::new();
            let mut touched_writers = vec![false; self.chunk_writers.len()];

            while let Some(bytes) = rx.recv().await {
                object_size = object_size
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| StorageError::InvalidData)?;

                checksum.update(&bytes);

                let chunk = Chunk::new(bytes);
                let chunk_key = chunk.key;
                let writer_index = self.writer_for_hash(&chunk_key.hash, HashType::Chunk);

                self.chunk_writers[writer_index].send_chunk(chunk).await?;
                touched_writers[writer_index] = true;
                chunk_keys.push(chunk_key);
            }

            Ok::<_, StorageError>((
                chunk_keys,
                object_size,
                *checksum.finalize().as_bytes(),
                touched_writers,
            ))
        };

        let (chunking_result, writing_result) = tokio::join!(chunking, writing);
        let (chunk_keys, object_size, checksum, touched_writers) = writing_result?;
        chunking_result?;

        if let Some(expected_size) = expected_size {
            if object_size != expected_size {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "object size did not match its declared size",
                ));
            }
        }

        let mut pending_syncs = Vec::new();

        for (index, touched) in touched_writers.into_iter().enumerate() {
            if touched {
                let rx = self.chunk_writers[index].sync().await?;
                pending_syncs.push(rx);
            }
        }

        for rx in pending_syncs {
            rx.await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer dropped"))??;
        }

        let creation_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| io::Error::new(io::ErrorKind::Other, error))?
            .as_millis() as u64;

        // let key = blake3::hash(key.as_str().as_bytes());

        // let manifest_writer = self.writer_for_hash(key.as_bytes(), HashType::Object);

        Ok(())
    }

    async fn get_object() {}
    async fn delete_object() {}
    async fn head_object() {}
}

impl Engine {
    fn writer_for_hash(&self, hash: &[u8; 32], hash_type: HashType) -> usize {
        match hash_type {
            HashType::Chunk => {
                let selector =
                    u64::from_be_bytes(hash[..8].try_into().expect("hash prefix is 8 bytes"));
                (selector % self.chunk_writers.len() as u64) as usize
            }
            HashType::Object => {
                let selector =
                    u64::from_be_bytes(hash[..8].try_into().expect("hash prefix is 8 bytes"));
                (selector % self.manifest_writers.len() as u64) as usize
            }
        }
    }
}

#[derive(Clone)]
pub struct WriteHandle<R: WriterRole> {
    tx: mpsc::Sender<R::Command>,
    pub index: R::Index,
}

impl WriteHandle<ChunkWriter> {
    pub async fn send_chunk(
        &self,
        chunk: Chunk,
    ) -> Result<oneshot::Receiver<Result<(), StorageError>>, StorageError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ChunkCommand::PutChunk {
                chunk,
                reply: reply_tx,
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer is closed"))?;
        Ok(reply_rx)
    }

    pub async fn sync(&self) -> io::Result<oneshot::Receiver<io::Result<()>>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriterCommand::Sync { reply: reply_tx })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer is closed"))?;

        Ok(reply_rx)
    }
}

impl WriteHandle<ObjectWriter> {
    pub async fn put_manifest(&self, object: Object) -> io::Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriterCommand::PutManifest {
                object,
                reply: reply_tx,
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer is closed"))?;
        Ok(())
    }
}
