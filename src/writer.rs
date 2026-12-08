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
use tokio::sync::mpsc;

//TODO: implement chunk writer functionality and create a status variable to decalre success on install and should reply object manifest for creation
//of objects
//TODO: settle on format to write the manifests in the packfiles and also serialization and deserialization of data is huge i guess
//TODO: also should do some clean up
//TODO: Tests tests tests tests tests !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!

pub enum ChunkCommand {
    PutChunk {
        chunk: Chunk,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    Sync {
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    Abort {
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

pub enum WriterState {
    Ready,
    Recovering,
    Rotating,
    Failed,
    Stopped,
}

pub struct ChunkWritten {
    key: ChunkKey, 
    ptr:DiskPointer
}

pub struct ManifestWritten(ObjectMeta);

pub struct ChunkWriter<F: PackFile> {
    id: u32,
    rx: async_channel::Receiver<ChunkCommand>,
    done_tx: mpsc::Sender<Result<ChunkWritten, StorageError>>,
    file: F,
    next_segment_id: u32,
    max_segment_bytes: u64,
    state: WriterState,
}

pub struct ObjectWriter<F: PackFile> {
    id: u32,
    rx: mpsc::Receiver<ManifestCommand>,
    done_tx: mpsc::Sender<Result<ManifestWritten, StorageError>>,
    file: F,
    next_segment_id: u32,
    max_segment_bytes: u64,
    state: WriterState,
}

impl<F: PackFile> ChunkWriter<F> {
    fn new(
        id: u32,
        rx: async_channel::Receiver<ChunkCommand>,
        done_tx: mpsc::Sender<Result<ChunkWritten, StorageError>>,
        file: F, 
        segment_size: u64

    ) -> Self {
        Self {
            id, 
            rx, 
            done_tx, 
            file, 
            next_segment_id: 1, 
            max_segment_bytes: segment_size,
            state:WriterState::Ready
        }
    }


    async fn run(&mut self)  {
        while let Ok(command) = self.rx.recv_blocking() {
            match  command  {
                ChunkCommand::PutChunk { chunk, reply } => {
                    let header = RecordHeader::new(RecordType::Chunk, &chunk.data).unwrap();
                    let dp  = self.file.write_record(header, chunk.data.as_ref()).unwrap();
                    self.done_tx.send(Ok(ChunkWritten{ptr: dp, key: chunk.key})).await;
                    reply.send(Ok(())).await;
                }
                ChunkCommand::Sync { reply } => {
                }
                ChunkCommand::Abort { reply } => {

                }
            }
        }
    }
}
