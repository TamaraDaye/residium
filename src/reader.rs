#![allow(unused)]
use crate::errors::StorageError;
use crate::storage::{Chunk, ChunkIndex, ChunkKey, DiskPointer, Entry, ObjectIndex, ObjectKey};
use postcard;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::{future::Future, io, marker::PhantomData, path::PathBuf};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use std::fs::File;
use tokio::sync::{mpsc, oneshot};
use tokio::task;
use std::os::unix::prelude::FileExt;

pub trait ReaderRole {
    type Index;
    const FILE_PREFIX: &'static str;
}

pub enum GetCommand {
    GetObject,
    GetChunk,
}

pub enum ReaderState {
    Ready,
    Failed,
    Stopped,
}

impl ReaderRole for ObjectReader {
    type Index = ObjectIndex;
    const FILE_PREFIX: &'static str = "manifest";
}

impl ReaderRole for ChunkReader {
    type Index = ChunkIndex;
    const FILE_PREFIX: &'static str = "chunk";
}
pub struct ObjectReader;
pub struct ChunkReader;

pub struct ReadActor<R: ReaderRole> {
    id: u32,
    rx: mpsc::Receiver<GetCommand>,
    index: R::Index,
    data_dir: Option<PathBuf>,
    state: ReaderState,
    _role: PhantomData<R>,
}

impl<R: ReaderRole> ReadActor<R> {
    pub fn new(
        id: u32,
        rx: mpsc::Receiver<GetCommand>,
        index: R::Index,
        data_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            id,
            rx,
            index,
            data_dir,
            state: ReaderState::Ready,
            _role: PhantomData,
        }
    }
}

impl ReadActor<ObjectReader> {
    pub fn read(&self, object: ObjectKey) {
        let index = self.index.read().unwrap();

        let manifest = index.get(&object).unwrap();

        match manifest {
            Entry::Tombstone {
                key,
                deletion_time,
                version,
            } => todo!(),
            Entry::Ptr(disk_ptr) => {}
        }
    }

    pub fn read_manifest(&self, ptr: DiskPointer) -> Result<(), StorageError> {
        let data = self.data_dir.as_ref().unwrap().join(format!(
            "{}_{}",
            <ObjectReader as ReaderRole>::FILE_PREFIX,
            ptr.writer_id
        ));

        let mut buffer: Vec<u8> = Vec::with_capacity(ptr.record_size as usize);

        let file = File::open(data).unwrap();
        file.read_exact_at(&mut buffer, ptr.offset).unwrap();
        Ok(())
    }
}
