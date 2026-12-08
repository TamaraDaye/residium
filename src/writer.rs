#![allow(unused)]

use crate::storage::{
    Chunk, ChunkIndex, ChunkKey, DiskPointer, Entry, Manifest, ObjectIndex, ObjectKey, ObjectMeta,
    PackFile, RecordHeader, RecordType, Tombstone,
};

use crate::errors::StorageError;
use std::sync::Arc;
use tokio::sync::mpsc;

//TODO: implement chunk writer functionality and create a status variable to decalre success on install and should reply object manifest for creation
//of objects
//TODO: settle on format to write the manifests in the packfiles and also serialization and deserialization of data is huge i guess
//TODO: also should do some clean up
//TODO: Tests tests tests tests tests !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!

const MAX_WRITE_BATCH: usize = 32;

pub enum ChunkCommand {
    PutChunk {
        chunk: Chunk,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    Sync {
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
}

pub enum ManifestCommand {
    PutManifest {
        manifest: Manifest,
        reply: mpsc::Sender<Result<ObjectMeta, StorageError>>,
    },
    PutTombstone {
        tombstone: Tombstone,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    Sync {
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    Shutdown {
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterState {
    Ready,
    Rotating,
    Failed,
    Stopped,
}

pub struct ChunkWritten {
    pub key: ChunkKey,
    pub result: Result<DiskPointer, StorageError>,
    pub reply: mpsc::Sender<Result<(), StorageError>>,
}

pub enum ManifestWritten {
    Manifest {
        meta: ObjectMeta,
        result: Result<DiskPointer, StorageError>,
        reply: mpsc::Sender<Result<ObjectMeta, StorageError>>,
    },
    Tombstone {
        tombstone: Tombstone,
        result: Result<DiskPointer, StorageError>,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
}

pub struct ChunkWriter<F: PackFile> {
    id: u32,
    rx: async_channel::Receiver<ChunkCommand>,
    done_tx: mpsc::Sender<ChunkWritten>,
    file: F,
    next_segment_id: u32,
    max_segment_bytes: u64,
    state: WriterState,
}

impl<F: PackFile> ChunkWriter<F> {
    pub fn new(
        id: u32,
        rx: async_channel::Receiver<ChunkCommand>,
        done_tx: mpsc::Sender<ChunkWritten>,
        file: F,
        next_segment_id: u32,
        max_segment_bytes: u64,
    ) -> Self {
        Self {
            id,
            rx,
            done_tx,
            file,
            next_segment_id,
            max_segment_bytes,
            state: WriterState::Ready,
        }
    }

    pub fn run(mut self) {
        let mut batch = Vec::with_capacity(MAX_WRITE_BATCH);

        while let Ok(first) = self.rx.recv_blocking() {
            batch.push(first);
            while batch.len() < MAX_WRITE_BATCH {
                match self.rx.try_recv() {
                    Ok(cmd) => batch.push(cmd),
                    Err(_) => break,
                }
            }

            let mut pending_chunks = Vec::with_capacity(batch.len());
            let mut sync_replies = Vec::new();

            for cmd in batch.drain(..) {
                match cmd {
                    ChunkCommand::PutChunk { chunk, reply } => {
                        let res = self.write_chunk(&chunk);
                        pending_chunks.push((chunk.key, res, reply));
                    }
                    ChunkCommand::Sync { reply } => {
                        sync_replies.push(reply);
                    }
                }
            }

            // Single flush + fdatasync for the entire batch
            let sync_res = self.file.sync();
            if sync_res.is_err() {
                self.state = WriterState::Failed;
            }

            for (key, write_res, reply) in pending_chunks {
                let result = match (&sync_res, write_res) {
                    (Ok(()), Ok(ptr)) => Ok(ptr),
                    (Err(err), _) => Err(err.clone()),
                    (_, Err(err)) => Err(err),
                };

                if self
                    .done_tx
                    .blocking_send(ChunkWritten { key, result, reply })
                    .is_err()
                {
                    self.state = WriterState::Stopped;
                    return;
                }
            }

            for reply in sync_replies {
                let _ = reply.blocking_send(sync_res.clone());
            }

            if self.state == WriterState::Failed {
                return;
            }
        }

        self.state = WriterState::Stopped;
    }

    fn write_chunk(&mut self, chunk: &Chunk) -> Result<DiskPointer, StorageError> {
        self.maybe_rotate()?;
        let header = RecordHeader::new(RecordType::Chunk, chunk.data.as_ref())?;
        self.file.write_record(header, chunk.data.as_ref())
    }

    fn maybe_rotate(&mut self) -> Result<(), StorageError> {
        if self.file.offset() >= self.max_segment_bytes {
            self.state = WriterState::Rotating;
            self.file.rotate_segment(self.next_segment_id)?;
            self.next_segment_id += 1;
            self.state = WriterState::Ready;
        }
        Ok(())
    }
}

pub struct ObjectWriter<F: PackFile> {
    id: u32,
    rx: mpsc::Receiver<ManifestCommand>,
    done_tx: mpsc::Sender<ManifestWritten>,
    file: F,
    next_segment_id: u32,
    max_segment_bytes: u64,
    state: WriterState,
}

impl<F: PackFile> ObjectWriter<F> {
    pub fn new(
        id: u32,
        rx: mpsc::Receiver<ManifestCommand>,
        done_tx: mpsc::Sender<ManifestWritten>,
        file: F,
        next_segment_id: u32,
        max_segment_bytes: u64,
    ) -> Self {
        Self {
            id,
            rx,
            done_tx,
            file,
            next_segment_id,
            max_segment_bytes,
            state: WriterState::Ready,
        }
    }

    pub fn run(mut self) {
        let mut batch = Vec::with_capacity(MAX_WRITE_BATCH);

        while let Some(first) = self.rx.blocking_recv() {
            batch.push(first);
            while batch.len() < MAX_WRITE_BATCH {
                match self.rx.try_recv() {
                    Ok(cmd) => batch.push(cmd),
                    Err(_) => break,
                }
            }

            enum PendingManifest {
                Manifest {
                    meta: ObjectMeta,
                    res: Result<DiskPointer, StorageError>,
                    reply: mpsc::Sender<Result<ObjectMeta, StorageError>>,
                },
                Tombstone {
                    tombstone: Tombstone,
                    res: Result<DiskPointer, StorageError>,
                    reply: mpsc::Sender<Result<(), StorageError>>,
                },
            }

            let mut pending = Vec::with_capacity(batch.len());
            let mut sync_replies = Vec::new();
            let mut shutdown_reply = None;

            for cmd in batch.drain(..) {
                match cmd {
                    ManifestCommand::PutManifest { manifest, reply } => {
                        let meta = manifest.meta();
                        let res = self.write_manifest(&manifest);
                        pending.push(PendingManifest::Manifest { meta, res, reply });
                    }
                    ManifestCommand::PutTombstone { tombstone, reply } => {
                        let res = self.write_tombstone(&tombstone);
                        pending.push(PendingManifest::Tombstone {
                            tombstone,
                            res,
                            reply,
                        });
                    }
                    ManifestCommand::Sync { reply } => {
                        sync_replies.push(reply);
                    }
                    ManifestCommand::Shutdown { reply } => {
                        shutdown_reply = Some(reply);
                        break; // stop draining commands after Shutdown
                    }
                }
            }

            let sync_res = self.file.sync();
            if sync_res.is_err() {
                self.state = WriterState::Failed;
            }

            for item in pending {
                let msg = match item {
                    PendingManifest::Manifest { meta, res, reply } => {
                        let result = match (&sync_res, res) {
                            (Ok(()), Ok(ptr)) => Ok(ptr),
                            (Err(err), _) => Err(err.clone()),
                            (_, Err(err)) => Err(err),
                        };
                        ManifestWritten::Manifest {
                            meta,
                            result,
                            reply,
                        }
                    }
                    PendingManifest::Tombstone {
                        tombstone,
                        res,
                        reply,
                    } => {
                        let result = match (&sync_res, res) {
                            (Ok(()), Ok(ptr)) => Ok(ptr),
                            (Err(err), _) => Err(err.clone()),
                            (_, Err(err)) => Err(err),
                        };
                        ManifestWritten::Tombstone {
                            tombstone,
                            result,
                            reply,
                        }
                    }
                };

                if self.done_tx.blocking_send(msg).is_err() {
                    self.state = WriterState::Stopped;
                    return;
                }
            }

            for reply in sync_replies {
                let _ = reply.blocking_send(sync_res.clone());
            }

            if let Some(reply) = shutdown_reply {
                let _ = reply.blocking_send(sync_res);
                self.state = WriterState::Stopped;
                return;
            }

            if self.state == WriterState::Failed {
                return;
            }
        }

        self.state = WriterState::Stopped;
    }

    fn write_manifest(&mut self, manifest: &Manifest) -> Result<DiskPointer, StorageError> {
        self.maybe_rotate()?;
        let (header, payload) = manifest.encode()?;
        self.file.write_record(header, payload.as_ref())
    }

    fn write_tombstone(&mut self, tombstone: &Tombstone) -> Result<DiskPointer, StorageError> {
        self.maybe_rotate()?;
        let payload = tombstone.encode()?;
        let header = RecordHeader::new(RecordType::Tombstone, &payload)?;
        self.file.write_record(&header, &payload)
    }

    fn maybe_rotate(&mut self) -> Result<(), StorageError> {
        if self.file.offset() >= self.max_segment_bytes {
            self.state = WriterState::Rotating;
            self.file.rotate_segment(self.next_segment_id)?;
            self.next_segment_id += 1;
            self.state = WriterState::Ready;
        }
        Ok(())
    }
}
