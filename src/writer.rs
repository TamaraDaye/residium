#![allow(unused)]

use crate::storage::{
    Chunk, ChunkIndex, ChunkKey, DiskPointer, Entry, Object, ObjectIndex, ObjectKey, ObjectManifest, PackFile, RecordHeader, RecordType, Tombstone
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

const RECORD_HEADER_LEN: usize = 42;
const FORMAT_VERSION: u8 = 1;
const SEGMENT_SIZE: usize = 512 << 20; //512mb per chunk file

impl SegmentIo for File {
    async fn open(
        data_dir: Option<&Path>,
        prefix: &str,
        writer_id: u32,
        segment_id: u32,
    ) -> Result<Self, StorageError> {
        let dir = data_dir.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing data_dir for disk file",
            )
        })?;
        let path = dir.join(format!("writer_{writer_id}_{segment_id}.pack"));

        OpenOptions::new()
            .create(true)
            .write(true)
            .append(true)
            .open(path)
            .await
            .map_err(StorageError::Io)
    }

    async fn sync(&mut self) -> Result<(), StorageError> {
        self.sync_data().await.map_err(StorageError::Io)
    }
}

// impl SegmentIo for io::Cursor<Vec<u8>> {
//     async fn open(_dir: Option<&Path>, _writer_id: u32, _segment_id: u32) -> io::Result<Self> {
//         Ok(io::Cursor::new(Vec::new()))
//     }

//     async fn sync(&mut self) -> io::Result<()> {
//         Ok(())
//     }
// }
//

pub enum ChunkCommand {
    PutChunk {
        chunk: Chunk,
        reply: oneshot::Sender<Result<(), StorageError>>,
    },

    Sync {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<(), StorageError>>,
    },
}

pub enum ManifestCommand {
    PutManifest {
        object: Object,
        reply: oneshot::Sender<Result<ObjectManifest, StorageError>>,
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

fn encode_header(payload_length: u64, hash: &[u8], record: RecordType) -> [u8; RECORD_HEADER_LEN] {
    let mut header = [0u8; RECORD_HEADER_LEN];

    header[0] = FORMAT_VERSION;

    header[1] = record as u8;

    header[2..10].copy_from_slice(&payload_length.to_le_bytes());

    header[10..].copy_from_slice(hash);

    header
}

pub struct ChunkWriter;
pub struct ObjectWriter;


pub fn encode_object_manifest_header(object: &Object) -> Vec<u8> {
    let manifest = Vec::new();


    manifest
}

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

pub trait SegmentIo: AsyncWrite + Unpin + Sized + Send {
    fn open(
        data_dir: Option<&Path>,
        prefix: &str,
        writer_id: u32,
        segment_id: u32,
    ) -> impl Future<Output = Result<Self, StorageError>> + Send;
    fn sync(&mut self) -> impl Future<Output = Result<(), StorageError>> + Send;
}

pub struct WriterActor<R: WriterRole, F: AsyncWrite + Unpin> {
    id: u32,
    rx: mpsc::Receiver<R::Command>,
    index: R::Index,
    state: WriterState,
    data_dir: Option<PathBuf>,
    file: PackFile<F>,
    _role: PhantomData<R>,
}

impl<R: WriterRole, F: SegmentIo> WriterActor<R, F> {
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

    async fn write(&mut self, header: &[u8], data: &[u8]) -> Result<DiskPointer, StorageError> {
        if self.file.size + header.len() + data.len() > SEGMENT_SIZE {
            self.rotate_pack().await?;
        }

        let start_dp = self.file.write_data(header).await?;
        self.file.write_data(data).await?;

        Ok(DiskPointer {
            record_size: (header.len() + data.len()) as u64,
            ..start_dp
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

impl<F: SegmentIo> WriterActor<ChunkWriter, F> {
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

impl<F: SegmentIo> WriterActor<ObjectWriter, F> {
    pub async fn run(&mut self) {
        while let Some(cmd) = self.rx.recv().await {
            match cmd {
                ManifestCommand::PutManifest { object, reply } => {
                    // self.index is concretely ObjectIndex
                    // Serialize, hash serialized bytes for header, self.write(), insert Entry::Ptr(dp)

                }
                
                ManifestCommand::PutTombstone { tombstone, reply } => { /* ... */ }

                ManifestCommand::Sync { reply } => {
                    let _ = reply.send(self.file.pack.sync().await);
                }
                ManifestCommand::Shutdown { reply } => {
                    let _ = reply.send(self.file.pack.sync().await);
                    self.state = WriterState::Stopped;
                    break;
                }
            }
        }
    }
}
