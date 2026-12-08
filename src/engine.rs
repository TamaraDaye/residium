#![allow(unused)]
use crate::chunker::Chunker;
use crate::errors::StorageError;
use crate::storage::{
    Chunk, ChunkIndex, ChunkKey, DiskPointer, Manifest, ManifestBuilder, ObjectIndex, ObjectKey,
    ObjectMeta, Tombstone,
};
use crate::writer::{ChunkCommand, ChunkWriter, ManifestCommand, ObjectWriter, WriterRole};
use blake3::Hasher;
use bytes::Bytes;
use std::io;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::try_join;

use futures::stream::{FuturesUnordered, StreamExt};

const MAX_IN_FLIGHT_PUTS: usize = 16;

//TODO: seperate object writer from chunk writer with queue for object manifests and introduce proper replies

const CHUNK_QUEUE_CAPACITY: usize = 16;

pub struct Engine {
    chunk_store: ChunkStore,
    object_store: ObjectStore,
}

pub struct ChunkStore {
    receiver: mpsc::Receiver<ChunkCommand>,
    index: ChunkIndex,
    chunk_writers: Vec<WriteHandle<ChunkWriter>>,
}


impl ChunkStore {
    fn new(){}

    async fn run_store(){}
}

impl ObjectStore {
    fn new(){}

    async fn run_store(){}
}

pub struct ObjectStore {
    receiver: mpsc::Receiver<ManifestCommand>,
    index: ObjectIndex,
    writers: Vec<WriteHandle<ObjectWriter>>,
}

pub struct UploadSession<R> {
    key: ObjectKey,
    body: R,
    expected_size: Option<u64>,
    content_type: Option<String>,
    chunker: Chunker,
    chunk_receiver: mpsc::Receiver<Bytes>,
    chunk_store: mpsc::Sender<ChunkCommand>,
    object_store: mpsc::Sender<ManifestCommand>,
}

fn writer_for_hash(hash: &[u8; 8], writer_len: u64) -> usize {
    let selector = u64::from_be_bytes(hash[..].try_into().unwrap());
    (selector % writer_len) as usize
}

async fn produce_chunks<R: AsyncRead + Unpin>(
    mut chunker: Chunker,
    expected_size: Option<u64>,
    mut body: R,
) -> Result<(), StorageError> {
    if let Some(size) = expected_size {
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

async fn store_chunks(
    mut receiver: mpsc::Receiver<Bytes>,
    store: mpsc::Sender<ChunkCommand>,
    key: ObjectKey,
    content_type: Option<String>,
    expected_size: Option<u64>,
) -> Result<Manifest, StorageError> {
    let mut builder = ManifestBuilder::new(key, content_type);

    let mut pending = FuturesUnordered::new();

    while let Some(bytes) = receiver.recv().await {
        let chunk = Chunk::new(bytes);

        builder.push(&chunk)?;

        let (reply_tx, reply_rx) = oneshot::channel();

        store
            .send(ChunkCommand::PutChunk {
                chunk,
                reply: reply_tx,
            })
            .await
            .map_err(|_| StorageError::WriterClosed)?;

        pending.push(async move { reply_rx.await.map_err(|_| StorageError::ReceiverClosed)? });

        if pending.len() >= MAX_IN_FLIGHT_PUTS {
            pending.next().await.ok_or(StorageError::ReceiverClosed)??;
        }
    }

    while let Some(result) = pending.next().await {
        result?;
    }

    let manifest = builder.finalize();

    if let Some(expected) = expected_size {
        if manifest.object_size != expected {
            return Err(StorageError::SizeMismatch);
        }
    }

    Ok(manifest)
}

async fn store_manifest(
    store: mpsc::Sender<ManifestCommand>,
    manifest: Manifest,
) -> Result<ObjectMeta, StorageError> {
    let (reply_tx, reply_rx) = oneshot::channel();

    store.send(ManifestCommand::PutManifest {
        manifest,
        reply: reply_tx,
    })
    .await
    .map_err(|_| StorageError::WriterClosed)?;

    reply_rx
        .await
        .map_err(|_| StorageError::ReceiverClosed)?
}

impl<R: AsyncRead + Unpin> UploadSession<R> {
    async fn store_object(self) -> Result<ObjectMeta, StorageError> {
        let Self {
            key,
            body,
            expected_size,
            content_type,
            chunker,
            chunk_receiver,
            chunk_store,
            object_store,
        } = self;

        let producer = produce_chunks(chunker, expected_size, body);

        let consumer = store_chunks(
            chunk_receiver,
            chunk_store,
            key,
            content_type,
            expected_size,
        );
        let (_, manifest) = tokio::try_join!(producer, consumer)?;

        store_manifest(object_store, manifest).await
    }
}

pub struct ObjectUpload<R> {
    pub key: ObjectKey,
    pub body: R,
    pub content_type: Option<String>,
    pub expected_size: Option<u64>,
}


impl Engine {
    // pub fn begin_upload<R>(&self, upload: ObjectUpload<R>) -> UploadSession<R>
    // where
    //     R: AsyncRead + Unpin,
    // {
    //     let (tx, rx) = mpsc::channel(CHUNK_QUEUE_CAPACITY);

    //     UploadSession {
    //         key: upload.key,
    //         body: upload.body,
    //         expected_size: upload.expected_size,
    //         content_type: upload.content_type,

    //         chunker: Chunker::new(tx),
    //         chunk_receiver: rx,

    //         chunk_store: self.chunk_store.clone(),
    //         object_store: self.object_store.clone(),

    //         manifest_builder: ManifestBuilder::new(),
    //     }
    // }
    //
    //

    async fn get_object() {}
    async fn delete_object() {}
    async fn head_object() {}
}


#[derive(Clone)]
pub struct WriteHandle<R: WriterRole> {
    tx: mpsc::Sender<R::Command>,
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
