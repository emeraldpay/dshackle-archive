// Copyright 2026 EmeraldPay Ltd
//
// Licensed under the Apache License, Version 2.0

use std::collections::HashMap;
use std::io::{Write};
use std::sync::{Arc};
use std::sync::atomic::{AtomicI64, Ordering};
use anyhow::anyhow;
use apache_avro::types::Record;
use apache_avro::{Writer};
use async_trait::async_trait;
use futures_util::{StreamExt};
use object_store::buffered::BufWriter;
use object_store::{GetResult, ObjectStore, ObjectStoreExt};
use object_store::path::Path;
use tokio::{
    sync::{
        mpsc::Receiver,
        oneshot
    },
    io::AsyncWriteExt
};
use tokio::sync::mpsc::Sender;
use tokio::sync::Mutex;
use crate::archiver::datakind::{DataKind, DataOptions};
use crate::archiver::filenames::{Filenames, Level, LevelDouble, LevelSingle};
use crate::archiver::range::Range;
use crate::formats::avro;
use crate::notify::Location;
use crate::record::ArchiveRow;
use crate::storage::{
    avro_reader, find_incomplete_by_listing, DeleteFailure, MissingTables, object_reader::ResumableObjectRead,
    sorted_files, FileReference, ReadTarget, RecordStream, ScanTarget, TargetFile,
    TargetFileReader, TargetFileWriter, WriteTarget,
};

pub struct ObjectsStorage<S: ObjectStore> {
    os: Arc<S>,
    bucket: String,
    filenames: Filenames,
}

impl<S: ObjectStore>  ObjectsStorage<S>{
    pub fn new(os: Arc<S>, bucket: String, filenames: Filenames) -> Self {
        Self { os, bucket, filenames }
    }
}

#[async_trait]
impl<S: ObjectStore> WriteTarget for ObjectsStorage<S> {

    type Writer = NewObjectsFile<'static>;

    async fn create(&self, kind: DataKind, range: &Range, overwrite: bool) -> anyhow::Result<Option<NewObjectsFile<'static>>> {
        let filename = Path::from(self.filenames.path(&kind, range));
        if !overwrite {
            let exists = self.os.head(&filename).await;
            if exists.is_ok() {
                return Ok(None);
            }
        }
        Ok(Some(NewObjectsFile::new(self.os.clone(), kind, range.clone(), self.bucket.clone(), filename)))
    }
}

#[async_trait]
impl<S: ObjectStore> ScanTarget for ObjectsStorage<S> {
    async fn find_incomplete_tables(
        &self,
        blocks: Range,
        tx_options: &DataOptions,
    ) -> anyhow::Result<Vec<MissingTables>> {
        find_incomplete_by_listing(self, blocks, tx_options).await
    }
}

#[async_trait]
impl<S: ObjectStore> ReadTarget for ObjectsStorage<S> {

    type Reader = ExisingObjectsFile;

    async fn delete(&self, path: &FileReference) -> anyhow::Result<()> {
        let path = Path::from(path.path.clone());
        let removed = self.os.delete(&path).await;
        if let Err(err) = removed {
            return Err(anyhow!("Failed to remove file: {:?}", err));
        }
        Ok(())
    }

    async fn delete_all(&self, files: Vec<FileReference>) -> Result<(), DeleteFailure> {
        // S3 deletes up to 1000 objects in one `DeleteObjects` request, which takes about as long as a single
        // `DELETE`, and is much less likely to be throttled than thousands of them
        let mut left: HashMap<Path, FileReference> = files.into_iter()
            .map(|file| (Path::from(file.path.clone()), file))
            .collect();
        let mut first_error = self.delete_batch(&mut left).await;
        if !left.is_empty() {
            // The `DeleteObjects` is a POST, which the client doesn't retry after a broken connection or a timeout,
            // and it doesn't retry the errors of particular objects either. A batch is up to 1000 files, so a single
            // network failure would leave all of them, while deleting a file again does no harm.
            tracing::warn!("Failed to delete {} files, retrying: {}", left.len(), first_error.as_deref().unwrap_or("not confirmed"));
            first_error = self.delete_batch(&mut left).await.or(first_error);
        }
        DeleteFailure::check(left.into_values().collect(), first_error)
    }

    async fn open(&self, path: &FileReference) -> anyhow::Result<ExisingObjectsFile> {
        let object_path = Path::from(path.path.clone());
        let get_result = self.os.get(&object_path).await?;
        let file = ExisingObjectsFile {
            os: self.os.clone(),
            bucket: self.bucket.clone(),
            path: object_path.clone(),
            kind: path.kind.clone(),
            stream: Mutex::new(get_result),
        };
        Ok(file)
    }

    fn list(&self, range: Range) -> anyhow::Result<Receiver<FileReference>> {
        let (tx_single, rx_single) = tokio::sync::mpsc::channel(2);
        let filenames = self.filenames.clone();
        let os = self.os.clone();
        let range_clone = range.clone();
        tokio::spawn(async move {
            Self::list_single(os, tx_single, filenames, &range_clone).await;
        });

        let (tx_range, rx_range) = tokio::sync::mpsc::channel(2);
        let filenames = self.filenames.clone();
        let os = self.os.clone();
        tokio::spawn(async move {
            Self::list_ranges(os, tx_range, filenames, &range).await;
        });

        let sorted = sorted_files::merge_sort(rx_single, rx_range);

        Ok(sorted)
    }

    fn table_path(&self, kind: DataKind, range: &Range) -> String {
        Path::from(self.filenames.path(&kind, range)).to_string()
    }
}

impl<S: ObjectStore> ObjectsStorage<S> {
    ///
    /// Delete the objects, removing each one confirmed as deleted from `left`. Returns the first error, if any.
    async fn delete_batch(&self, left: &mut HashMap<Path, FileReference>) -> Option<String> {
        let paths: Vec<object_store::Result<Path>> = left.keys().cloned().map(Ok).collect();
        let mut results = self.os.delete_stream(futures_util::stream::iter(paths).boxed());
        let mut first_error = None;
        while let Some(result) = results.next().await {
            match result {
                Ok(path) => { left.remove(&path); },
                Err(e) => { first_error.get_or_insert_with(|| e.to_string()); },
            }
        }
        first_error
    }

    async fn list_single(os: Arc<S>, tx: Sender<FileReference>, filenames: Filenames, range: &Range) {
        let level = LevelDouble::new(&filenames, range.start());
        let offset = filenames.offset(&range.first());
        Self::list_by_steps(os, tx, range, level, offset, &filenames).await;
    }

    async fn list_ranges(os: Arc<S>, tx: Sender<FileReference>, filenames: Filenames, range: &Range) {
        let level = LevelSingle::new(&filenames, range.start());
        let offset = filenames.offset(range);
        Self::list_by_steps(os, tx, range, level, offset, &filenames).await;
    }

    async fn list_by_steps<L: Level>(os: Arc<S>, tx: Sender<FileReference>, range: &Range, mut level: L, file_prefix: String, filenames: &Filenames) {
        let mut prev: Option<Path> = None;
        while level.height() <= range.end() && !tx.is_closed() {
            let path = Path::from(level.dir().as_str());
            let offset = path.clone().join(file_prefix.clone());
            if prev.is_some() && prev.as_ref().unwrap() == &path {
                tracing::error!(range = display(range), "Checking the same dir twice");
                return
            }
            prev = Some(path.clone());
            tracing::debug!(range = display(range), "List dir: {:?} starting from {:?}", path, offset);
            let mut list = os.list_with_offset(Some(&path), &offset);
            while let Some(next) = list.next().await {
                if next.is_err() {
                    tracing::warn!(range = display(range), "Cannot read dir: {:?}", next.err().unwrap());
                    break
                }
                let meta = next.unwrap();
                if tx.is_closed() {
                    tracing::trace!(range = display(range), "Channel closed");
                    return
                }
                let filename = meta.location.filename();
                if filename.is_none() {
                    tracing::trace!(range = display(range), "No filename: {:?}", meta.location);
                    continue
                }
                let filename = filename.unwrap();
                let is_archive = filenames.parse(filename);
                if is_archive.is_none() {
                    tracing::debug!(range = display(range), "Not an archive: {}", filename);
                    continue
                }
                let (kind, file_range) = is_archive.unwrap();
                if file_range.is_intersected_with(&range) {
                    let r = FileReference {
                        range: file_range,
                        kind,
                        path: meta.location.to_string(),
                        size: Some(meta.size),
                    };
                    if let Err(e) = tx.send(r).await {
                        tracing::warn!(range = display(range), "Error listing archives: {:?}", e);
                        return
                    }
                } else if file_range.start() > range.end() {
                    tracing::trace!(range = display(range), "End of the range: {}", file_range.start());
                    return
                } else {
                    tracing::trace!(range = display(range), "Not in the range: {}", file_range.start());
                }
            }
            tracing::trace!(range = display(range), "Trying with next level...");
            level = level.next();
        }
        tracing::trace!(range = display(range), "End of the range");
    }
}

pub struct NewObjectsFile<'a> {
    pipe: ObjectWriterPipe,
    writer: Mutex<Writer<'a, ObjectWriterPipe>>,
    /// The result of the background writer: the written size, or why the object was not written
    closed: oneshot::Receiver<Result<usize, String>>,

    bucket: String,
    path: Path,
    kind: DataKind,
    range: Range,
}

impl TargetFile for NewObjectsFile<'_> {
    fn get_url(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.path.to_string())
    }
}

impl NewObjectsFile<'_> {
    ///
    /// Append a pre-encoded Avro [`Record`] to the object. Used by code paths that
    /// read existing Avro files and copy records (e.g., compaction) where converting
    /// through [`ArchiveRow`] would be redundant.
    pub(crate) async fn append_record(&self, data: Record<'_>) -> anyhow::Result<()> {
        let size: usize = {
            let mut writer = self.writer.lock().await;
            writer.append_value(data).map_err(|e| anyhow!("IO Error: {:?}", e))?
        };
        crate::progress::on_bytes(crate::metrics::Direction::Write, size);
        crate::metrics::add_bytes(&self.kind, crate::metrics::Direction::Write, size);
        self.pipe.apply_backpressure().await?;
        Ok(())
    }
}

#[async_trait]
impl TargetFileWriter for NewObjectsFile<'_> {

    async fn append(&self, row: ArchiveRow) -> anyhow::Result<()> {
        let record = avro::encode_row(row)?;
        self.append_record(record).await
    }

    async fn append_avro_record(&self, data: Record<'_>) -> anyhow::Result<()> {
        self.append_record(data).await
    }

    fn locations(&self) -> Vec<(Range, Location)> {
        vec![(self.range.clone(), Location::File { url: self.get_url() })]
    }

    async fn close(self: Self) -> anyhow::Result<()> {
        // Avro doesn't always write the data to the underlying writer immediately, and needs to be
        // flushed independently before closing the file. Otherwise, the file is correct but missing the last appended record(s).
        // Note that the flush should not be called on each append because in that case it misses some of the optimization/compaction/etc
        // that Avro uses where there are multiple records.
        {
            let mut writer = self.writer.lock().await;
            // most of the data of a small file is written only here, as it doesn't fill even one Avro block
            let size = writer.flush().map_err(|e| anyhow!("IO Error: {:?}", e))?;
            crate::progress::on_bytes(crate::metrics::Direction::Write, size);
            crate::metrics::add_bytes(&self.kind, crate::metrics::Direction::Write, size);
            let _ = self.pipe.channel.send(WriteOp::Close);
        }

        let url = self.get_url();
        let total_size = self.closed.await
            .map_err(|_| anyhow!("Writer of {} stopped without a result", url))?
            .map_err(|e| anyhow!("Object {} is not written: {}", url, e))?;
        tracing::trace!("Close object: {} ({} bytes written)", url, total_size);
        Ok(())
    }
}

#[derive(Debug)]
pub struct ExisingObjectsFile {
    /// Kept to re-open the object when its body breaks in the middle of the download
    os: Arc<dyn ObjectStore>,
    bucket: String,
    path: Path,
    kind: DataKind,
    stream: Mutex<GetResult>
}

impl TargetFile for ExisingObjectsFile {
    fn get_url(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.path.to_string())
    }
}

impl TargetFileReader for ExisingObjectsFile {
    fn read(self) -> anyhow::Result<RecordStream> {
        let path = self.path.clone();
        let kind = self.kind.clone();
        let url = self.get_url();
        tracing::trace!(path = path.to_string(), "Start reading avro file");

        let std_reader = ResumableObjectRead::new(self.os, path, self.stream.into_inner());

        Ok(avro_reader::consume_sync(kind, avro::schema_for(kind), url, std_reader))
    }
}

impl NewObjectsFile<'_> {
    fn new(storage: Arc<dyn ObjectStore>, kind: DataKind, range: Range, bucket: String, path: Path) -> Self {
        tracing::debug!("Create object: s3://{}/{}", bucket, path.to_string());
        let buf = BufWriter::new(storage, path.clone());
        let (closed_tx, closed_rx) = oneshot::channel();
        let pipe = Self::pipe_start(buf, closed_tx);
        let writer = avro::new_writer(kind, pipe.clone()).expect("Writer with codec");
        Self {
            pipe,
            writer: Mutex::new(writer),
            closed: closed_rx,
            bucket,
            path,
            kind,
            range,
        }
    }

    ///
    /// Starts a pipe from a Synchronized writer to Async writer
    fn pipe_start(mut buf: BufWriter, on_close: oneshot::Sender<Result<usize, String>>) -> ObjectWriterPipe {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let in_flight = Arc::new(AtomicI64::new(0));
        let in_flight_inner = in_flight.clone();
        tokio::spawn(async move {
            let mut total_size = 0;
            while let Some(op) = rx.recv().await {
                match op {
                    WriteOp::Data(data) => {
                        match buf.write_all(data.as_slice()).await {
                            Err(e) => {
                                // nothing can be written after a broken write, and the caller must learn
                                // about it on close instead of getting an incomplete object
                                let _ = on_close.send(Err(format!("Failed to write: {}", e)));
                                return;
                            }
                            Ok(_) => {
                                total_size += data.len();
                                in_flight_inner.fetch_sub(data.len() as i64, Ordering::Relaxed);
                            }
                        }
                    }
                    WriteOp::Flush => {
                        if let Err(e) = buf.flush().await {
                            let _ = on_close.send(Err(format!("Failed to flush: {}", e)));
                            return;
                        }
                    }
                    WriteOp::Close => {
                        // the upload is finished only by the shutdown, i.e., a failure here means no object at all
                        let result = buf.shutdown().await
                            .map(|_| total_size)
                            .map_err(|e| format!("Failed to finish the upload: {}", e));
                        let _ = on_close.send(result);
                        return;
                    }
                    WriteOp::Await(tx) => {
                        let _ = tx.send(());
                    }
                }
            }
            rx.close();
        });
        ObjectWriterPipe::new(tx, in_flight)
    }

}

#[derive(Debug)]
enum WriteOp {
    /// Write data to the object
    Data(Vec<u8>),
    /// Flush the buffer
    Flush,
    /// Close the writing, like flush but the writing is not possible after this
    Close,
    /// Async-friendly operation to wait until all queued operations are applied
    Await(oneshot::Sender<()>)
}

/// A pipe from a Synchronized writer to Async writer
/// Avro writes synchronously, but actual storages like S3 (object_store) are async
#[derive(Clone)]
struct ObjectWriterPipe {
    channel: Arc<tokio::sync::mpsc::UnboundedSender<WriteOp>>,
    // use i64 as a counter just to avoid any ordering related issues; we just care if at
    // some point it was too large, and it doesn't matter if at other times it may subtract before adding
    in_flight: Arc<AtomicI64>,
}

impl ObjectWriterPipe {
    fn new(channel: tokio::sync::mpsc::UnboundedSender<WriteOp>, in_flight: Arc<AtomicI64>) -> Self {
        Self {
            channel: Arc::new(channel),
            in_flight,
        }
    }

    /// If the pipe has more than 4MB of in-flight data, wait until the background
    /// writer drains the queue, then reset the counter.
    async fn apply_backpressure(&self) -> anyhow::Result<()> {
        if self.in_flight.load(Ordering::Relaxed) > 4 * 1024 * 1024 {
            let (tx, rx) = oneshot::channel();
            self.channel.send(WriteOp::Await(tx))?;
            rx.await?;
            self.in_flight.store(0, Ordering::Relaxed);
        }
        Ok(())
    }
}

impl Write for ObjectWriterPipe {

    /// Send data to the pipe, but it could be written much later
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.channel.send(WriteOp::Data(buf.to_vec()))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "Already closed"))?;
        self.in_flight.fetch_add(buf.len() as i64, Ordering::Relaxed);
        Ok(buf.len())
    }

    ///
    /// Awaits the actual inner stream flushed all the in-flight data
    /// Otherwise the pipe can be overflown (which causes OOM) or corrupt data if closed in a wrong time / wrong order
    fn flush(&mut self) -> std::io::Result<()> {
        self.channel.send(WriteOp::Flush)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "Already closed"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use chrono::Utc;
    use object_store::memory::InMemory;
    use object_store::PutPayload;
    use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
    use crate::record::{BlockchainType as ArchiveBlockchainType, Field};
    use futures::stream::StreamExt;
    use crate::testing;

    fn sample_block_row(height: u64) -> ArchiveRow {
        use chrono::TimeZone;
        ArchiveRow {
            kind: DataKind::Blocks,
            blockchain_type: ArchiveBlockchainType::Ethereum,
            blockchain_id: "ETH".to_string(),
            archive_ts: Utc::now(),
            height,
            block_id: "0xdfe2e70d6c116a541101cecbb256d7402d62125f6ddc9b607d49edc989825c64".to_string(),
            timestamp: Utc.timestamp_millis_opt(0x55ba43eb_i64 * 1000).unwrap(),
            parent_id: Some("0xdb10afd3efa45327eb284c83cc925bd9bd7966aea53067c1eebe0724d124ec1e".to_string()),
            tx_index: None,
            tx_id: None,
            tx_count: None,
            fields: vec![Field::BlockJson(vec![1, 2, 3])],
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn can_write() {
        testing::start_test();
        let mem = Arc::new(InMemory::new());
        let file = Box::new(NewObjectsFile::new(mem.clone(), DataKind::Blocks, Range::Single(100.into()), "test".to_string(), Path::from("test.avro")));
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let added = file.append(sample_block_row(100)).await;
        if let Err(e) = added {
            panic!("Error: {:?}", e);
        }
        assert_eq!(
            file.locations(),
            vec![(
                Range::Single(100.into()),
                Location::File { url: "s3://test/test.avro".to_string() }
            )]
        );
        let closed = file.close().await;
        if let Err(e) = closed {
            panic!("Error: {:?}", e);
        }

        let mut files_stream = mem.list(None);
        let mut files = vec![];
        while let Some(file) = files_stream.next().await.transpose().unwrap() {
            files.push((file.location.to_string(), file.size));
        }
        println!("Files: {:?}", files);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0, "test.avro");
        assert!(files[0].1 > 500);
    }

    async fn list(
        range: Range,
        all: Vec<&str>,
    ) -> Vec<FileReference> {
        let mem = Arc::new(InMemory::new());

        for path in all {
            mem.put(
                &Path::from(path),
                PutPayload::from_static(&[1]),
            ).await.unwrap();
        }

        let storage = ObjectsStorage::new(mem.clone(), "test".to_string(), Filenames::with_dir("archive/eth".to_string()));

        let files = storage.list(range);
        if let Err(e) = files {
            panic!("Error: {:?}", e);
        }
        let files = ReceiverStream::new(files.unwrap());
        files.collect::<Vec<FileReference>>().await
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_whole() {
        testing::start_test();
        let files = list(
            Range::new(021000000, 022000000),
            vec![
                "archive/eth/021000000/021596000/021596362.block.avro",
                "archive/eth/021000000/021596000/021596362.txes.avro",
                "archive/eth/021000000/021596000/021596363.block.avro",
                "archive/eth/021000000/021596000/021596363.txes.avro",
            ]
        ).await;

        assert_eq!(files.len(), 4);
        assert_eq!(files[0].path, "archive/eth/021000000/021596000/021596362.block.avro");
        assert_eq!(files[1].path, "archive/eth/021000000/021596000/021596362.txes.avro");
        assert_eq!(files[1].kind, DataKind::Transactions);
        assert_eq!(files[1].range, Range::Single(21596362.into()));
        assert_eq!(files[2].path, "archive/eth/021000000/021596000/021596363.block.avro");
        assert_eq!(files[2].kind, DataKind::Blocks);
        assert_eq!(files[3].range, Range::Single(21596363.into()));
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_part() {
        let files = list(
            Range::new(021596363, 021596364),
            vec![
                "archive/eth/021000000/021596000/021596362.block.avro",
                "archive/eth/021000000/021596000/021596362.txes.avro",
                "archive/eth/021000000/021596000/021596363.block.avro",
                "archive/eth/021000000/021596000/021596363.txes.avro",
                "archive/eth/021000000/021596000/021596364.block.avro",
                "archive/eth/021000000/021596000/021596364.txes.avro",
                "archive/eth/021000000/021596000/021596365.block.avro",
                "archive/eth/021000000/021596000/021596365.txes.avro",
            ]
        ).await;

        assert_eq!(files.len(), 4);
        assert_eq!(files[0].path, "archive/eth/021000000/021596000/021596363.block.avro");
        assert_eq!(files[1].path, "archive/eth/021000000/021596000/021596363.txes.avro");
        assert_eq!(files[2].path, "archive/eth/021000000/021596000/021596364.block.avro");
        assert_eq!(files[3].path, "archive/eth/021000000/021596000/021596364.txes.avro");
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_empty_start() {
        testing::start_test();
        let files = list(
            Range::new(21917490, 21918490),
            vec![
                "archive/eth/021000000/021918000/021918015.block.avro",
            ]
        ).await;

        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "archive/eth/021000000/021918000/021918015.block.avro");
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_no_files() {
        let files = list(
            Range::new(021596370, 021596375),
            vec![
                "archive/eth/021000000/021596000/021596362.block.avro",
                "archive/eth/021000000/021596000/021596362.txes.avro",
                "archive/eth/021000000/021596000/021596363.block.avro",
                "archive/eth/021000000/021596000/021596363.txes.avro",
            ]
        ).await;

        assert_eq!(files.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_multi_levels() {
        let files = list(
            Range::new(21_500_000, 21_600_000),
            vec![
                "archive/eth/021000000/021596000/021596362.block.avro",
                "archive/eth/021000000/021596000/021596362.txes.avro",
                "archive/eth/021000000/021596000/021596363.block.avro",
                "archive/eth/021000000/021596000/021596363.txes.avro",
                "archive/eth/021000000/021597000/021597111.block.avro",
                "archive/eth/021000000/021597000/021597111.txes.avro",
                "archive/eth/021000000/021598000/021598444.txes.avro",
            ]
        ).await;

        assert_eq!(files.len(), 7);
        assert_eq!(files[0].path, "archive/eth/021000000/021596000/021596362.block.avro");
        assert_eq!(files[1].path, "archive/eth/021000000/021596000/021596362.txes.avro");
        assert_eq!(files[6].path, "archive/eth/021000000/021598000/021598444.txes.avro");
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn test_list_with_ranges() {
        testing::start_test();
        let files = list(
            Range::new(21_500_000, 21_599_999),
            vec![
                "archive/eth/021000000/021596000/021596362.block.avro",
                "archive/eth/021000000/021596000/021596362.txes.avro",
                "archive/eth/021000000/range-021596000_021596999.blocks.avro",
                "archive/eth/021000000/range-021596000_021596999.txes.avro",
                "archive/eth/021000000/range-021597000_021597999.blocks.avro",
                "archive/eth/021000000/range-021597000_021597999.txes.avro",
                "archive/eth/021000000/range-021600000_021600999.blocks.avro",
                "archive/eth/021000000/range-021600000_021600999.txes.avro",
            ]
        ).await;

        println!("Files: {:?}", files);

        assert_eq!(files.len(), 6);
        assert_eq!(files[0].path, "archive/eth/021000000/range-021596000_021596999.blocks.avro");
        assert_eq!(files[1].path, "archive/eth/021000000/range-021596000_021596999.txes.avro");
        assert_eq!(files[2].path, "archive/eth/021000000/021596000/021596362.block.avro");
        assert_eq!(files[3].path, "archive/eth/021000000/021596000/021596362.txes.avro");
        assert_eq!(files[4].path, "archive/eth/021000000/range-021597000_021597999.blocks.avro");
        assert_eq!(files[5].path, "archive/eth/021000000/range-021597000_021597999.txes.avro");
    }

    #[tokio::test(flavor = "multi_thread")]
    pub async fn write_and_read() {
        testing::start_test();
        let mem = Arc::new(InMemory::new());
        let path = Path::from("test.avro");
        let bucket = "test".to_string();


        let file = NewObjectsFile::new(mem.clone(), DataKind::Blocks, Range::new(0, 9_999), bucket.clone(), path.clone());
        for i in 0..10_000u64 {
            use chrono::TimeZone;
            let mut row = sample_block_row(i);
            row.timestamp = Utc
                .timestamp_millis_opt(0x55ba43eb_i64 * 1000 + (i as i64) * 12)
                .unwrap();
            file.append(row).await.unwrap();
        }
        Box::new(file).close().await.unwrap();

        let file = ExisingObjectsFile {
            os: mem.clone(),
            bucket,
            path: path.clone(),
            kind: DataKind::Blocks,
            stream: Mutex::new(mem.get(&path).await.unwrap()),
        };

        let mut records_stream = file.read().unwrap();
        let mut records = vec![];
        while let Some(record) = records_stream.recv().await {
            records.push(record);
        }

        assert_eq!(records.len(), 10_000);
    }
}
