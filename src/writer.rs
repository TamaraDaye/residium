#![allow(unused)]

use crate::storage::{
    Chunk, ChunkIndex, ChunkKey, DiskPointer, Entry, Manifest, ObjectIndex, ObjectKey, ObjectMeta,
    PackFile, RecordHeader, RecordType, Tombstone,
};

use crate::errors::StorageError;
use postcard;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::{future::Future, io, marker::PhantomData, path::PathBuf};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

//TODO: implement chunk writer functionality and create a status variable to decalre success on install and should reply object manifest for creation
//of objects
//TODO: settle on format to write the manifests in the packfiles and also serialization and deserialization of data is huge i guess
//TODO: also should do some clean up
//TODO: Tests tests tests tests tests !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!


pub enum ChunkCommand {
    PutChunk {
        chunk: Chunk,
        reply: oneshot::Sender<Result<(), StorageError>>,
    },

    Sync {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
    Abort {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
}

pub enum ManifestCommand {
    PutManifest {
        manifest: Manifest,
        reply: oneshot::Sender<Result<ObjectMeta, StorageError>>,
    },

    PutTombstone {
        tombstone: Tombstone,
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
    Sync {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },

    Shutdown {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
}

pub trait WriterRole: Send + 'static {
    type Index: Clone + Send + Sync + 'static;
    type Command: Send + 'static;
    const FILE_PREFIX: &'static str;
}

pub enum WriterState {
    Ready,
    Recovering,
    Rotating,
    Failed,
    Stopped,
}

pub struct ChunkWriter;
pub struct ObjectWriter;

impl WriterRole for ChunkWriter {
    type Index = ChunkIndex;
    type Command = ChunkCommand;
    const FILE_PREFIX: &'static str = "chunk";
}

impl WriterRole for ObjectWriter {
    type Index = ObjectIndex;
    type Command = ManifestCommand;
    const FILE_PREFIX: &'static str = "manifest";
}

pub struct Writer<R: WriterRole, F: AsyncWrite + Unpin> {
    id: u32,
    rx: mpsc::Receiver<R::Command>,
    index: R::Index,
    state: WriterState,
    data_dir: Option<PathBuf>,
    file: PackFile<F>,
    _role: PhantomData<R>,
}

impl<R: WriterRole, F: SegmentIo> Writer<R, F> {
    pub async fn new(
        id: u32,
        rx: mpsc::Receiver<R::Command>,
        data_dir: Option<PathBuf>,
        index: R::Index,
    ) -> Result<Self, StorageError> {
        let writer = F::open(data_dir.as_deref(), R::FILE_PREFIX, id, 0).await?;
        Ok(Self {
            id,
            rx,
            index,
            state: WriterState::Ready,
            data_dir,
            file: PackFile::new(writer, id),
            _role: PhantomData,
        })
    }

    async fn rotate_pack(&mut self) -> Result<(), StorageError> {
        self.state = WriterState::Rotating;

        if let Err(e) = self.file.pack.flush().await.and_then(|_| Ok(())) {
            self.state = WriterState::Failed;
            return Err(StorageError::Io(e));
        }
        self.file.pack.sync().await?;

        let next_segment_id = self.file.segment_id + 1;

        match F::open(
            self.data_dir.as_deref(),
            R::FILE_PREFIX,
            self.id,
            next_segment_id,
        )
        .await
        {
            Ok(next_writer) => {
                self.file.reset_segment(next_writer, next_segment_id);
                self.state = WriterState::Ready;
                Ok(())
            }
            Err(e) => {
                self.state = WriterState::Failed;
                Err(e)
            }
        }
    }
}

impl<F: SegmentIo> Writer<ChunkWriter, F> {
    pub async fn run(&mut self) {
        while let Some(cmd) = self.rx.recv().await {
            match cmd {
                ChunkCommand::PutChunk { chunk, reply } => {
                    let exists = self.index.read().unwrap().contains_key(&chunk.key);

                    if exists {
                        let _ = reply.send(Ok(()));
                        continue;
                    }

                    let header =
                        encode_header(chunk.key.length as u64, &chunk.key.hash, RecordType::Chunk);

                    let res = match self.write(&header, &chunk.chunk).await {
                        Ok(dp) => {
                            self.index.write().unwrap().insert(chunk.key, dp);
                            Ok(())
                        }
                        Err(e) => Err(e),
                    };

                    let _ = reply.send(res);
                }

                ChunkCommand::Sync { reply } => {
                    let _ = reply.send(self.file.pack.sync().await);
                }
                ChunkCommand::Shutdown { reply } => {
                    let _ = reply.send(self.file.pack.sync().await);
                    self.state = WriterState::Stopped;
                    break;
                }
            }
        }
    }
}

