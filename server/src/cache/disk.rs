use std::{
    collections::{HashMap, VecDeque, hash_map},
    fs::File,
    hash::{Hash, Hasher},
    io::ErrorKind,
    mem::MaybeUninit,
    num::NonZeroUsize,
    os::unix::fs::FileExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use aligned_vec::{AVec, RuntimeAlign};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex, RwLock};
use tokio::sync::oneshot;
use tracing::{debug, info, warn};
use zeroize::Zeroize;

use super::{
    CacheKey, CacheValue, DiskCacheConfig, DiskCapacity,
    memory::IdentityBuildHasher,
    ttl::{
        AbortOnPanic, DISK_AEAD_NONCE_LEN, DISK_AEAD_TAG_LEN, EpochKeyRing, OpenError, SealError,
        SealedHeader, Ttl,
    },
};
use crate::{
    service::{MAX_OBJECT_SIZE, PAGE_SIZE},
    types::{Checksum, ObjectKey, ObjectKind, Priority, ReplicaName},
};

const IO_ALIGN: usize = 4096;
const REGION_HEADROOM_BYTES: u64 = 64 * 1024;
pub(crate) const REGION_SIZE: u64 = 4 * PAGE_SIZE + REGION_HEADROOM_BYTES;
const _: () = assert!(REGION_SIZE.is_multiple_of(IO_ALIGN as u64));
const MIN_REGIONS: usize = 2;
const WRITE_BUF_BYTES: usize = PAGE_SIZE as usize + 16 * 1024;
pub(crate) const WRITE_QUEUE_MAX_BYTES: u64 = 2 * REGION_SIZE;
const WRITE_QUEUE_SHRINK_THRESHOLD: usize = 1024;
const READ_QUEUE_MAX_LEN: usize = 128;
const READ_QUEUE_HIGH_RESERVE: usize = 32;
const READ_MAX_INFLIGHT_BYTES: u64 = 256 * 1024 * 1024;
const READ_HIGH_RESERVE_BYTES: u64 = 64 * 1024 * 1024;
const HIGH_BURST_BEFORE_NORMAL: usize = 4;
const DISK_READ_TIMEOUT: Duration = Duration::from_secs(2);
const DISK_INDEX_SHARDS: usize = 64;
const DISK_INDEX_SHARD_MASK: usize = DISK_INDEX_SHARDS - 1;
pub(crate) const ESTIMATED_INDEX_BYTES_PER_ENTRY: u64 = 96;
const INDEX_MEMORY_PERCENT: u64 = 4;
const MIN_INDEX_ENTRIES: u64 = 65_536;
const SMALL_READ_COPY_LIMIT: usize = 64 * 1024;

const DISK_MAGIC: [u8; 4] = *b"C0E2";
const CHECKSUM_ALG_NONE: u8 = 0;
const CHECKSUM_ALG_CRC64NVME: u8 = 1;
const MAX_CHECKSUM_LEN: usize = 8;
const NONCE_OFFSET: usize = 16;
const TAG_OFFSET: usize = NONCE_OFFSET + DISK_AEAD_NONCE_LEN;
const OUTER_HEADER_LEN: usize = TAG_OFFSET + DISK_AEAD_TAG_LEN;
const INNER_HEADER_LEN: usize = 44;
const ENTRY_HEADER_LEN: usize = OUTER_HEADER_LEN + INNER_HEADER_LEN;
const _: () = assert!(
    ENTRY_HEADER_LEN
        + MAX_CHECKSUM_LEN
        + ObjectKind::MAX_LEN
        + ObjectKey::MAX_LEN
        + ReplicaName::MAX_LEN
        + PAGE_SIZE as usize
        <= WRITE_BUF_BYTES
);

const GEN_MASK: u64 = 0x0000_0000_FFFF_FFFF;
const READER_SHIFT: u32 = 32;
const READER_ONE: u64 = 1u64 << READER_SHIFT;
const READER_COUNT_MASK: u64 = 0x7FFF_FFFF;
const RECLAIMING_BIT: u64 = 1u64 << 63;

type AlignedBuf = AVec<u8, RuntimeAlign>;

fn zeroed_aligned_buf(len: usize) -> AlignedBuf {
    debug_assert!(len > 0 && len.is_multiple_of(IO_ALIGN));
    let mut buf = AlignedBuf::with_capacity(IO_ALIGN, len);
    buf.resize(len, 0);
    buf
}

fn read_aligned_exact_at(file: &File, offset: u64, len: usize) -> std::io::Result<AlignedBuf> {
    debug_assert!(offset.is_multiple_of(IO_ALIGN as u64));
    debug_assert!(len > 0 && len.is_multiple_of(IO_ALIGN));
    let mut buf = AlignedBuf::with_capacity(IO_ALIGN, len);
    let mut done = 0usize;
    while done < len {
        #[expect(
            unsafe_code,
            reason = "buf has capacity >= len and is uniquely owned; MaybeUninit permits uninitialized bytes"
        )]
        let remaining = unsafe {
            std::slice::from_raw_parts_mut(
                buf.as_mut_ptr().add(done).cast::<MaybeUninit<u8>>(),
                len - done,
            )
        };
        match rustix::io::pread(file, remaining, offset + done as u64) {
            Ok((init, _)) => {
                if init.is_empty() {
                    return Err(std::io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "unexpected EOF while reading disk cache entry",
                    ));
                }
                done += init.len();
            }
            Err(rustix::io::Errno::INTR) => {}
            Err(err) => return Err(err.into()),
        }
    }
    #[expect(unsafe_code, reason = "pread initialized all len bytes")]
    unsafe {
        buf.set_len(len);
    }
    Ok(buf)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskStats {
    pub(crate) used_bytes: u64,
    pub(crate) capacity_bytes: u64,
    pub(crate) entries: u64,
    pub(crate) index_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct DiskReadHit {
    pub(crate) value: CacheValue,
    pub(crate) epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskWriteOutcome {
    Written,
    SkippedResident,
    Reinserted,
    DroppedQueueFull,
    Expired,
    Error,
}

impl DiskWriteOutcome {
    pub(crate) const fn as_label(self) -> &'static str {
        match self {
            Self::Written => "written",
            Self::SkippedResident => "skipped_resident",
            Self::Reinserted => "reinserted",
            Self::DroppedQueueFull => "dropped_queue_full",
            Self::Expired => "expired",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskReadOutcome {
    Hit,
    Miss,
    Expired,
    Stale,
    Corrupt,
    Shed,
    Error,
}

impl DiskReadOutcome {
    pub(crate) const fn as_label(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Expired => "expired",
            Self::Stale => "stale",
            Self::Corrupt => "corrupt",
            Self::Shed => "shed",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskReclaimReason {
    Capacity,
    IndexLimit,
}

impl DiskReclaimReason {
    pub(crate) const fn as_label(self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::IndexLimit => "index_limit",
        }
    }
}

pub(crate) trait DiskMetricsObserver: Send + Sync + 'static {
    fn record_io(&self, op: &'static str, bytes: u64, duration: Duration);
    fn record_write(&self, outcome: DiskWriteOutcome);
    fn record_read(&self, outcome: DiskReadOutcome);
    fn record_reclaim(&self, reason: DiskReclaimReason);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlotLocation {
    region_id: u32,
    generation: u32,
    offset: u32,
    len: u32,
    ttl_epoch: u64,
}

const _: () = assert!(size_of::<SlotLocation>() == 24);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DiskKey([u64; 2]);

impl Hash for DiskKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Low 64 bits drive hashbrown bucket/H2 probing; upper 64 bits drive shard selection.
        state.write_u64(self.0[0]);
    }
}

struct DiskIndex {
    shards: [RwLock<HashMap<DiskKey, SlotLocation, IdentityBuildHasher>>; DISK_INDEX_SHARDS],
    entries: AtomicU64,
}

impl DiskIndex {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                RwLock::new(HashMap::with_hasher(IdentityBuildHasher::default()))
            }),
            entries: AtomicU64::new(0),
        }
    }

    fn shard_idx(hash128: [u64; 2]) -> usize {
        (hash128[1] as usize) & DISK_INDEX_SHARD_MASK
    }

    fn get(&self, hash128: [u64; 2]) -> Option<SlotLocation> {
        self.shards[Self::shard_idx(hash128)]
            .read()
            .get(&DiskKey(hash128))
            .copied()
    }

    fn insert_if(
        &self,
        hash128: [u64; 2],
        loc: SlotLocation,
        should_replace: impl FnOnce(&SlotLocation) -> bool,
    ) -> bool {
        let mut shard = self.shards[Self::shard_idx(hash128)].write();
        match shard.entry(DiskKey(hash128)) {
            hash_map::Entry::Vacant(slot) => {
                slot.insert(loc);
                self.entries.fetch_add(1, Ordering::Relaxed);
                true
            }
            hash_map::Entry::Occupied(mut slot) => {
                if should_replace(slot.get()) {
                    slot.insert(loc);
                    true
                } else {
                    false
                }
            }
        }
    }

    fn remove_if(&self, hash128: [u64; 2], pred: impl FnOnce(&SlotLocation) -> bool) {
        let mut shard = self.shards[Self::shard_idx(hash128)].write();
        if let hash_map::Entry::Occupied(entry) = shard.entry(DiskKey(hash128))
            && pred(entry.get())
        {
            entry.remove();
            self.entries.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn entry_count(&self) -> u64 {
        self.entries.load(Ordering::Relaxed)
    }
}

struct RegionState {
    state: AtomicU64,
    write_epoch: AtomicU64,
    drain_mu: Mutex<()>,
    reader_drained: Condvar,
}

impl RegionState {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(1),
            write_epoch: AtomicU64::new(0),
            drain_mu: Mutex::new(()),
            reader_drained: Condvar::new(),
        }
    }

    fn generation(&self) -> u32 {
        (self.state.load(Ordering::Acquire) & GEN_MASK) as u32
    }

    fn live_write_epoch(&self, expected_gen: u32) -> Option<u64> {
        let epoch = self.write_epoch.load(Ordering::Acquire);
        let state = self.state.load(Ordering::Acquire);
        if (state & RECLAIMING_BIT) == 0 && (state & GEN_MASK) as u32 == expected_gen {
            Some(epoch)
        } else {
            None
        }
    }

    fn try_pin(self: &Arc<Self>, expected_gen: u32) -> Option<RegionPin> {
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            if (cur & RECLAIMING_BIT) != 0 || (cur & GEN_MASK) as u32 != expected_gen {
                return None;
            }
            let next = cur + READER_ONE;
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Some(RegionPin {
                        region: Arc::clone(self),
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn begin_reclaim_and_wait(&self) -> u32 {
        let prev = self.state.fetch_or(RECLAIMING_BIT, Ordering::AcqRel);
        let old_gen = (prev & GEN_MASK) as u32;
        if ((prev >> READER_SHIFT) & READER_COUNT_MASK) != 0 {
            let mut guard = self.drain_mu.lock();
            while ((self.state.load(Ordering::Acquire) >> READER_SHIFT) & READER_COUNT_MASK) != 0 {
                self.reader_drained.wait(&mut guard);
            }
        }
        old_gen
    }

    fn finish_reclaim(&self, old_gen: u32, new_epoch: u64) -> u32 {
        let next_gen = old_gen.wrapping_add(1).max(1);
        self.write_epoch.store(new_epoch, Ordering::Release);
        self.state.store(u64::from(next_gen), Ordering::Release);
        next_gen
    }
}

struct RegionPin {
    region: Arc<RegionState>,
}

impl Drop for RegionPin {
    fn drop(&mut self) {
        let prev = self.region.state.fetch_sub(READER_ONE, Ordering::AcqRel);
        let remaining = ((prev - READER_ONE) >> READER_SHIFT) & READER_COUNT_MASK;
        if remaining == 0 && (prev & RECLAIMING_BIT) != 0 {
            let _guard = self.region.drain_mu.lock();
            self.region.reader_drained.notify_all();
        }
    }
}

struct WriteItem {
    key: CacheKey,
    hash128: [u64; 2],
    value: CacheValue,
    ttl_epoch: u64,
    reinserted: bool,
    encoded_len: usize,
}

enum WriteCommand {
    Entry(WriteItem),
    #[cfg(test)]
    Flush(oneshot::Sender<()>),
}

struct WriteQueueState {
    commands: VecDeque<WriteCommand>,
    queued_bytes: u64,
    closed: bool,
}

struct WriteQueue {
    max_bytes: u64,
    state: Mutex<WriteQueueState>,
    not_empty: Condvar,
}

impl WriteQueue {
    fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            state: Mutex::new(WriteQueueState {
                commands: VecDeque::new(),
                queued_bytes: 0,
                closed: false,
            }),
            not_empty: Condvar::new(),
        }
    }

    fn item_bytes(item: &WriteItem) -> u64 {
        item.encoded_len as u64 + size_of::<WriteCommand>() as u64
    }

    fn pop_locked(state: &mut WriteQueueState) -> Option<WriteCommand> {
        let cmd = state.commands.pop_front()?;
        match cmd {
            WriteCommand::Entry(ref item) => state.queued_bytes -= Self::item_bytes(item),
            #[cfg(test)]
            WriteCommand::Flush(_) => {}
        }
        if state.commands.is_empty() && state.commands.capacity() > WRITE_QUEUE_SHRINK_THRESHOLD {
            state.commands.shrink_to(WRITE_QUEUE_SHRINK_THRESHOLD);
        }
        Some(cmd)
    }

    fn try_push(&self, item: WriteItem, protected: bool) -> bool {
        let mut state = self.state.lock();
        if state.closed {
            return false;
        }
        let item_bytes = Self::item_bytes(&item);
        let limit = if protected {
            self.max_bytes
        } else {
            self.max_bytes / 2
        };
        if !state.commands.is_empty() && state.queued_bytes.saturating_add(item_bytes) > limit {
            return false;
        }
        state.queued_bytes += item_bytes;
        state.commands.push_back(WriteCommand::Entry(item));
        self.not_empty.notify_one();
        true
    }

    #[cfg(test)]
    fn push_flush(&self, tx: oneshot::Sender<()>) {
        let mut state = self.state.lock();
        if state.closed {
            let _ = tx.send(());
            return;
        }
        state.commands.push_back(WriteCommand::Flush(tx));
        self.not_empty.notify_one();
    }

    fn pop_blocking(&self) -> Option<WriteCommand> {
        let mut state = self.state.lock();
        loop {
            if let Some(cmd) = Self::pop_locked(&mut state) {
                return Some(cmd);
            }
            if state.closed {
                return None;
            }
            self.not_empty.wait(&mut state);
        }
    }

    fn try_pop(&self) -> Option<WriteCommand> {
        let mut state = self.state.lock();
        Self::pop_locked(&mut state)
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.commands.clear();
        state.queued_bytes = 0;
        self.not_empty.notify_all();
    }
}

fn aligned_read_len(loc: SlotLocation) -> usize {
    let lead = loc.offset as usize & (IO_ALIGN - 1);
    (lead + loc.len as usize).next_multiple_of(IO_ALIGN)
}

struct ReadBytePermit {
    queue: Arc<ReadQueue>,
    priority: Priority,
    bytes: u64,
}

impl Drop for ReadBytePermit {
    fn drop(&mut self) {
        self.queue.release_bytes(self.priority, self.bytes);
    }
}

type ReadReply = Result<(DiskReadHit, ReadBytePermit), DiskReadOutcome>;

struct ReadJob {
    key: Arc<CacheKey>,
    hash128: [u64; 2],
    loc: SlotLocation,
    reply: oneshot::Sender<ReadReply>,
    permit: ReadBytePermit,
}

struct ReadQueueState {
    high: VecDeque<ReadJob>,
    normal: VecDeque<ReadJob>,
    inflight_high_bytes: u64,
    inflight_normal_bytes: u64,
    high_streak: usize,
    closed: bool,
}

struct ReadQueue {
    max_len: usize,
    normal_max_len: usize,
    max_bytes: u64,
    normal_max_bytes: u64,
    state: Mutex<ReadQueueState>,
    not_empty: Condvar,
}

impl ReadQueue {
    fn new(max_len: usize, reserve_high: usize, max_bytes: u64, reserve_high_bytes: u64) -> Self {
        let normal_max_len = max_len.saturating_sub(reserve_high).max(1);
        let normal_max_bytes = max_bytes.saturating_sub(reserve_high_bytes).max(1);
        Self {
            max_len,
            normal_max_len,
            max_bytes,
            normal_max_bytes,
            state: Mutex::new(ReadQueueState {
                high: VecDeque::new(),
                normal: VecDeque::new(),
                inflight_high_bytes: 0,
                inflight_normal_bytes: 0,
                high_streak: 0,
                closed: false,
            }),
            not_empty: Condvar::new(),
        }
    }

    fn try_enqueue(
        self: &Arc<Self>,
        priority: Priority,
        key: Arc<CacheKey>,
        hash128: [u64; 2],
        loc: SlotLocation,
    ) -> Option<oneshot::Receiver<ReadReply>> {
        let bytes = aligned_read_len(loc) as u64;
        let mut state = self.state.lock();
        let total_len = state.high.len() + state.normal.len();
        let total_bytes = state.inflight_high_bytes + state.inflight_normal_bytes;
        if state.closed || total_len >= self.max_len || total_bytes + bytes > self.max_bytes {
            return None;
        }
        match priority {
            Priority::High => {
                state.inflight_high_bytes += bytes;
            }
            Priority::Normal => {
                if state.normal.len() >= self.normal_max_len
                    || state.inflight_normal_bytes + bytes > self.normal_max_bytes
                {
                    return None;
                }
                state.inflight_normal_bytes += bytes;
            }
        }
        let (reply, rx) = oneshot::channel();
        let job = ReadJob {
            key,
            hash128,
            loc,
            reply,
            permit: ReadBytePermit {
                queue: Arc::clone(self),
                priority,
                bytes,
            },
        };
        match priority {
            Priority::High => state.high.push_back(job),
            Priority::Normal => state.normal.push_back(job),
        }
        self.not_empty.notify_one();
        Some(rx)
    }

    fn release_bytes(&self, priority: Priority, bytes: u64) {
        let mut state = self.state.lock();
        match priority {
            Priority::High => state.inflight_high_bytes -= bytes,
            Priority::Normal => state.inflight_normal_bytes -= bytes,
        }
    }

    fn pop_blocking(&self) -> Option<ReadJob> {
        let mut state = self.state.lock();
        loop {
            let job = if !state.normal.is_empty()
                && (state.high.is_empty() || state.high_streak >= HIGH_BURST_BEFORE_NORMAL)
            {
                state.high_streak = 0;
                state.normal.pop_front()
            } else if let Some(job) = state.high.pop_front() {
                if state.normal.is_empty() {
                    state.high_streak = 0;
                } else {
                    state.high_streak += 1;
                }
                Some(job)
            } else {
                None
            };
            if let Some(job) = job {
                return Some(job);
            }
            if state.closed {
                return None;
            }
            self.not_empty.wait(&mut state);
        }
    }

    fn close(&self) {
        let dropped = {
            let mut state = self.state.lock();
            state.closed = true;
            state.high_streak = 0;
            self.not_empty.notify_all();
            (
                std::mem::take(&mut state.high),
                std::mem::take(&mut state.normal),
            )
        };
        drop(dropped);
    }
}

struct DiskShared {
    file: File,
    index: DiskIndex,
    regions: Box<[Arc<RegionState>]>,
    current_epoch: AtomicU64,
    oldest_live_epoch: AtomicU64,
    used_bytes: AtomicU64,
    max_entries: u64,
    crypto: EpochKeyRing,
    metrics: Arc<dyn DiskMetricsObserver>,
}

pub(crate) struct DiskCache {
    shared: Arc<DiskShared>,
    write_queue: Arc<WriteQueue>,
    read_queue: Arc<ReadQueue>,
    workers: Vec<JoinHandle<()>>,
}

pub(crate) fn validate_disk_capacity(capacity_bytes: u64) -> eyre::Result<usize> {
    let total_regions_u64 = capacity_bytes / REGION_SIZE;
    eyre::ensure!(
        total_regions_u64 >= MIN_REGIONS as u64,
        "disk capacity ({capacity_bytes} bytes) must hold at least {MIN_REGIONS} regions ({} bytes)",
        MIN_REGIONS as u64 * REGION_SIZE,
    );
    Ok(usize::try_from(total_regions_u64.min(u64::from(u32::MAX))).unwrap_or(usize::MAX))
}

pub(crate) fn resolve_max_index_entries(
    memory_size: u64,
    index_memory: Option<u64>,
) -> eyre::Result<u64> {
    if let Some(bytes) = index_memory {
        let max_entries = bytes / ESTIMATED_INDEX_BYTES_PER_ENTRY;
        eyre::ensure!(
            max_entries >= 1,
            "disk index memory ({bytes} bytes) must hold at least one index entry ({ESTIMATED_INDEX_BYTES_PER_ENTRY} bytes)"
        );
        Ok(max_entries)
    } else {
        let max_index_bytes =
            ((u128::from(memory_size) * u128::from(INDEX_MEMORY_PERCENT)) / 100) as u64;
        Ok((max_index_bytes / ESTIMATED_INDEX_BYTES_PER_ENTRY).max(MIN_INDEX_ENTRIES))
    }
}

impl DiskCache {
    pub(crate) fn open(
        config: &DiskCacheConfig,
        memory_size: u64,
        reserve_high_reads: bool,
        ttl: Option<Ttl>,
        metrics: Arc<dyn DiskMetricsObserver>,
    ) -> eyre::Result<Self> {
        let max_entries =
            resolve_max_index_entries(memory_size, config.index_memory.map(|size| size.as_u64()))?;
        std::fs::create_dir_all(&config.path).map_err(|err| {
            eyre::Report::new(err).wrap_err(format!(
                "failed to create disk cache directory {}",
                config.path.display()
            ))
        })?;
        warn_if_dir_non_empty(&config.path);
        let capacity_bytes = match config.capacity {
            DiskCapacity::Bytes(size) => size.as_u64(),
            DiskCapacity::Percent(percent) => percent_disk_capacity(&config.path, percent)?,
        };
        let total_regions = validate_disk_capacity(capacity_bytes)?;
        let effective_capacity = total_regions as u64 * REGION_SIZE;
        let file = tempfile::tempfile_in(&config.path).map_err(|err| {
            eyre::Report::new(err).wrap_err(format!(
                "failed to create ephemeral disk cache file in {}",
                config.path.display()
            ))
        })?;
        let direct_io = try_enable_direct_io(&file, &config.path);
        preallocate_ephemeral_file(&file, &config.path, effective_capacity)?;

        info!(
            path = ?config.path,
            capacity_bytes = effective_capacity,
            regions = total_regions,
            region_bytes = REGION_SIZE,
            max_index_entries = max_entries,
            direct_io,
            ttl_ms = ttl.as_ref().map(|ttl| ttl.policy().ttl_ms()),
            "opened encrypted ephemeral disk cache"
        );

        let regions = (0..total_regions)
            .map(|_| Arc::new(RegionState::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        regions[0].write_epoch.store(1, Ordering::Release);

        let crypto = EpochKeyRing::new(ttl)?;
        let shared = Arc::new(DiskShared {
            file,
            index: DiskIndex::new(),
            regions,
            current_epoch: AtomicU64::new(1),
            oldest_live_epoch: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            max_entries,
            crypto,
            metrics,
        });

        let write_queue = Arc::new(WriteQueue::new(WRITE_QUEUE_MAX_BYTES));
        let (high_reserve_len, high_reserve_bytes) = if reserve_high_reads {
            (READ_QUEUE_HIGH_RESERVE, READ_HIGH_RESERVE_BYTES)
        } else {
            (0, 0)
        };
        let read_queue = Arc::new(ReadQueue::new(
            READ_QUEUE_MAX_LEN,
            high_reserve_len,
            READ_MAX_INFLIGHT_BYTES,
            high_reserve_bytes,
        ));

        let reader_count = (thread::available_parallelism()
            .map_or(4, NonZeroUsize::get)
            .saturating_mul(2))
        .clamp(4, 8);

        let mut cache = Self {
            shared,
            write_queue,
            read_queue,
            workers: Vec::with_capacity(reader_count + 1),
        };

        for idx in 0..reader_count {
            let shared = Arc::clone(&cache.shared);
            let read_queue = Arc::clone(&cache.read_queue);
            let handle = thread::Builder::new()
                .name(format!("cachey-disk-r{idx}"))
                .spawn(move || reader_loop(&shared, &read_queue))?;
            cache.workers.push(handle);
        }

        {
            let shared = Arc::clone(&cache.shared);
            let write_queue = Arc::clone(&cache.write_queue);
            let handle = thread::Builder::new()
                .name("cachey-disk-w0".to_owned())
                .spawn(move || writer_loop(&shared, &write_queue))?;
            cache.workers.push(handle);
        }

        Ok(cache)
    }

    pub(crate) async fn read(
        &self,
        priority: Priority,
        key: impl Into<Arc<CacheKey>>,
        hash128: [u64; 2],
    ) -> Option<DiskReadHit> {
        let Some(loc) = self.shared.index.get(hash128) else {
            self.shared.metrics.record_read(DiskReadOutcome::Miss);
            return None;
        };
        if !self.shared.crypto.is_epoch_live(loc.ttl_epoch) {
            self.shared.index.remove_if(hash128, |cur| *cur == loc);
            self.shared.metrics.record_read(DiskReadOutcome::Expired);
            return None;
        }
        let Some(rx) = self
            .read_queue
            .try_enqueue(priority, key.into(), hash128, loc)
        else {
            self.shared.metrics.record_read(DiskReadOutcome::Shed);
            return None;
        };
        match tokio::time::timeout(DISK_READ_TIMEOUT, rx).await {
            Ok(Ok(Ok((hit, _permit)))) => {
                self.shared.metrics.record_read(DiskReadOutcome::Hit);
                Some(hit)
            }
            Ok(Ok(Err(outcome))) => {
                self.shared.metrics.record_read(outcome);
                None
            }
            Ok(Err(_)) => {
                self.shared.metrics.record_read(DiskReadOutcome::Error);
                None
            }
            Err(_) => {
                self.shared.metrics.record_read(DiskReadOutcome::Shed);
                None
            }
        }
    }

    pub(crate) fn enqueue_evicted(
        &self,
        key: CacheKey,
        hash128: [u64; 2],
        value: CacheValue,
        ttl_epoch: u64,
        from_main: bool,
    ) {
        if !self.shared.crypto.is_epoch_live(ttl_epoch) {
            self.shared.metrics.record_write(DiskWriteOutcome::Expired);
            return;
        }

        let reinserted = if let Some((loc, origin_write_epoch)) = self
            .shared
            .index
            .get(hash128)
            .filter(|loc| loc.ttl_epoch >= ttl_epoch)
            .and_then(|loc| {
                self.shared.regions[loc.region_id as usize]
                    .live_write_epoch(loc.generation)
                    .map(|origin| (loc, origin))
            }) {
            let current_write_epoch = self.shared.current_epoch.load(Ordering::Acquire);
            let oldest_live_write_epoch = self.shared.oldest_live_epoch.load(Ordering::Acquire);
            let live_span = current_write_epoch.saturating_sub(oldest_live_write_epoch);
            let capacity_bytes = self.shared.regions.len() as u64 * REGION_SIZE;
            let near_capacity =
                self.shared.used_bytes.load(Ordering::Relaxed) >= (capacity_bytes * 3) / 4;
            let near_index_cap =
                self.shared.index.entry_count() >= (self.shared.max_entries * 3) / 4;
            let under_pressure = near_capacity || near_index_cap || oldest_live_write_epoch > 1;
            if under_pressure
                && loc.ttl_epoch == ttl_epoch
                && live_span > 0
                && origin_write_epoch <= oldest_live_write_epoch.saturating_add(live_span / 4)
            {
                true
            } else {
                self.shared
                    .metrics
                    .record_write(DiskWriteOutcome::SkippedResident);
                return;
            }
        } else {
            false
        };

        let protected = from_main || reinserted;
        let encoded_len = entry_encoded_len(&key, &value);
        let item = WriteItem {
            key,
            hash128,
            value,
            ttl_epoch,
            reinserted,
            encoded_len,
        };
        if !self.write_queue.try_push(item, protected) {
            self.shared
                .metrics
                .record_write(DiskWriteOutcome::DroppedQueueFull);
        }
    }

    pub(crate) fn purge_expired_keys(&self) {
        self.shared.crypto.purge_expired();
    }

    #[cfg(test)]
    pub(crate) fn active_keys(&self) -> u64 {
        self.shared.crypto.active_keys()
    }

    pub(crate) fn stats(&self) -> DiskStats {
        let entries = self.shared.index.entry_count();
        DiskStats {
            used_bytes: self.shared.used_bytes.load(Ordering::Relaxed),
            capacity_bytes: self.shared.regions.len() as u64 * REGION_SIZE,
            entries,
            index_bytes: entries.saturating_mul(ESTIMATED_INDEX_BYTES_PER_ENTRY),
        }
    }

    #[cfg(test)]
    pub(crate) async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        self.write_queue.push_flush(tx);
        let _ = rx.await;
    }
}

impl Drop for DiskCache {
    fn drop(&mut self) {
        self.write_queue.close();
        self.read_queue.close();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn warn_if_dir_non_empty(dir: &Path) {
    if std::fs::read_dir(dir).is_ok_and(|entries| entries.flatten().next().is_some()) {
        warn!(
            path = ?dir,
            "disk cache directory is non-empty; existing files are unused by the ephemeral disk cache and reduce available space"
        );
    }
}

fn percent_disk_capacity(path: &Path, percent: u8) -> eyre::Result<u64> {
    eyre::ensure!(
        (1..100).contains(&percent),
        "disk capacity percentage ({percent}%) must be between 1 and 99"
    );
    let stat = rustix::fs::statvfs(path).map_err(|err| {
        eyre::Report::new(err).wrap_err(format!(
            "failed to stat filesystem capacity for disk cache directory {}",
            path.display()
        ))
    })?;
    let block_size = if stat.f_frsize > 0 {
        stat.f_frsize
    } else if stat.f_bsize > 0 {
        stat.f_bsize
    } else {
        4096
    };
    let avail_bytes = u128::from(stat.f_bavail).saturating_mul(u128::from(block_size));
    let cap = (avail_bytes * u128::from(percent)) / 100;
    Ok(u64::try_from(cap).unwrap_or(u64::MAX))
}

#[cfg(target_os = "linux")]
fn try_enable_direct_io(file: &File, dir: &Path) -> bool {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};

    let orig_flags = match fcntl_getfl(file) {
        Ok(flags) => flags,
        Err(err) => {
            warn!(
                ?dir,
                %err,
                "failed to read file flags for disk cache; falling back to buffered disk I/O"
            );
            return false;
        }
    };
    if let Err(err) = fcntl_setfl(file, orig_flags | OFlags::DIRECT) {
        warn!(
            ?dir,
            %err,
            "O_DIRECT unsupported on disk cache filesystem; falling back to buffered disk I/O"
        );
        return false;
    }
    let probe = zeroed_aligned_buf(IO_ALIGN);
    let probe_res = file
        .write_all_at(probe.as_slice(), 0)
        .and_then(|()| read_aligned_exact_at(file, 0, IO_ALIGN).map(|_| ()));
    if let Err(err) = probe_res {
        warn!(
            ?dir,
            %err,
            "4 KiB O_DIRECT probe failed; falling back to buffered disk I/O"
        );
        let _ = fcntl_setfl(file, orig_flags);
        return false;
    }
    true
}

#[cfg(not(target_os = "linux"))]
fn try_enable_direct_io(_file: &File, _dir: &Path) -> bool {
    false
}

#[cfg(target_os = "linux")]
fn preallocate_ephemeral_file(file: &File, dir: &Path, len: u64) -> eyre::Result<()> {
    match rustix::io::retry_on_intr(|| {
        rustix::fs::fallocate(file, rustix::fs::FallocateFlags::empty(), 0, len)
    }) {
        Ok(()) => Ok(()),
        Err(err)
            if err == rustix::io::Errno::OPNOTSUPP
                || err == rustix::io::Errno::NOSYS
                || err == rustix::io::Errno::INVAL =>
        {
            warn!(
                ?dir,
                %err,
                "fallocate unsupported on disk cache filesystem; using sparse allocation"
            );
            Ok(())
        }
        Err(err) => Err(eyre::eyre!(
            "failed to preallocate {len} bytes for disk cache in {}: {err}",
            dir.display()
        )),
    }
}

#[cfg(not(target_os = "linux"))]
fn preallocate_ephemeral_file(_file: &File, _dir: &Path, _len: u64) -> eyre::Result<()> {
    Ok(())
}

const fn checksum_encoded_len(checksum: Option<Checksum>) -> usize {
    match checksum {
        None => 0,
        Some(Checksum::Crc64Nvme(_)) => 8,
        Some(_) => unreachable!(),
    }
}

fn entry_encoded_len(key: &CacheKey, value: &CacheValue) -> usize {
    ENTRY_HEADER_LEN
        + checksum_encoded_len(key.checksum)
        + key.kind.len()
        + key.object.len()
        + value.replica.len()
        + value.data.len()
}

fn entry_aad(loc: SlotLocation) -> [u8; 20] {
    let mut aad = [0u8; 20];
    aad[0..4].copy_from_slice(&DISK_MAGIC);
    aad[4..8].copy_from_slice(&loc.region_id.to_be_bytes());
    aad[8..12].copy_from_slice(&loc.generation.to_be_bytes());
    aad[12..16].copy_from_slice(&loc.offset.to_be_bytes());
    aad[16..20].copy_from_slice(&loc.len.to_be_bytes());
    aad
}

fn write_inner_payload(dst: &mut [u8], key: &CacheKey, value: &CacheValue) {
    let kind = key.kind.as_bytes();
    let object = key.object.as_bytes();
    let replica = value.replica.as_bytes();
    let data = value.data.as_ref();
    let crc_buf;
    let (checksum_alg, checksum_bytes): (u8, &[u8]) = match key.checksum {
        None => (CHECKSUM_ALG_NONE, &[]),
        Some(Checksum::Crc64Nvme(crc)) => {
            crc_buf = crc.to_be_bytes();
            (CHECKSUM_ALG_CRC64NVME, &crc_buf)
        }
        Some(_) => unreachable!("unsupported checksum algorithm"),
    };

    dst[0..2].copy_from_slice(&(kind.len() as u16).to_be_bytes());
    dst[2..4].copy_from_slice(&(object.len() as u16).to_be_bytes());
    dst[4..6].copy_from_slice(&(replica.len() as u16).to_be_bytes());
    dst[6] = checksum_alg;
    dst[7] = checksum_bytes.len() as u8;
    dst[8..16].copy_from_slice(&key.range.start.to_be_bytes());
    dst[16..24].copy_from_slice(&key.range.end.to_be_bytes());
    dst[24..32].copy_from_slice(&value.object_size.to_be_bytes());
    dst[32..36].copy_from_slice(&value.mtime.to_be_bytes());
    dst[36..40].copy_from_slice(&value.cached_at.to_be_bytes());
    dst[40..44].copy_from_slice(&(data.len() as u32).to_be_bytes());

    let mut pos = INNER_HEADER_LEN;
    dst[pos..pos + checksum_bytes.len()].copy_from_slice(checksum_bytes);
    pos += checksum_bytes.len();
    dst[pos..pos + kind.len()].copy_from_slice(kind);
    pos += kind.len();
    dst[pos..pos + object.len()].copy_from_slice(object);
    pos += object.len();
    dst[pos..pos + replica.len()].copy_from_slice(replica);
    pos += replica.len();
    dst[pos..pos + data.len()].copy_from_slice(data);
}

fn encode_entry(
    buf: &mut [u8],
    loc: SlotLocation,
    key: &CacheKey,
    value: &CacheValue,
    crypto: &EpochKeyRing,
) -> Result<(), SealError> {
    debug_assert_eq!(buf.len(), loc.len as usize);
    let aad = entry_aad(loc);
    write_inner_payload(&mut buf[OUTER_HEADER_LEN..], key, value);
    match crypto.seal_for_epoch(loc.ttl_epoch, &aad, &mut buf[OUTER_HEADER_LEN..]) {
        Ok(SealedHeader { nonce, tag }) => {
            buf[0..4].copy_from_slice(&DISK_MAGIC);
            buf[4..8].copy_from_slice(&loc.generation.to_be_bytes());
            buf[8..16].copy_from_slice(&loc.ttl_epoch.to_be_bytes());
            buf[NONCE_OFFSET..TAG_OFFSET].copy_from_slice(&nonce);
            buf[TAG_OFFSET..OUTER_HEADER_LEN].copy_from_slice(&tag);
            Ok(())
        }
        Err(err) => {
            buf.zeroize();
            Err(err)
        }
    }
}

enum DecodeError {
    Corrupt,
    KeyMismatch,
    Expired,
}

fn parse_and_decrypt_outer(
    buf: &mut AlignedBuf,
    lead: usize,
    loc: SlotLocation,
    crypto: &EpochKeyRing,
) -> Result<(usize, usize), DecodeError> {
    let entry_len = loc.len as usize;
    if entry_len < ENTRY_HEADER_LEN {
        return Err(DecodeError::Corrupt);
    }
    let (nonce, tag) = {
        let slice = buf.as_slice();
        let raw = slice
            .get(lead..lead + entry_len)
            .ok_or(DecodeError::Corrupt)?;
        if raw[0..4] != DISK_MAGIC {
            return Err(DecodeError::Corrupt);
        }
        let generation = u32::from_be_bytes(raw[4..8].try_into().unwrap());
        if generation != loc.generation {
            return Err(DecodeError::Corrupt);
        }
        let ttl_epoch = u64::from_be_bytes(raw[8..16].try_into().unwrap());
        if ttl_epoch != loc.ttl_epoch {
            return Err(DecodeError::Corrupt);
        }
        let nonce: [u8; DISK_AEAD_NONCE_LEN] = raw[NONCE_OFFSET..TAG_OFFSET].try_into().unwrap();
        let tag: [u8; DISK_AEAD_TAG_LEN] = raw[TAG_OFFSET..OUTER_HEADER_LEN].try_into().unwrap();
        (nonce, tag)
    };

    let aad = entry_aad(loc);
    let body_start = lead + OUTER_HEADER_LEN;
    let body_len = entry_len - OUTER_HEADER_LEN;
    crypto
        .open_in_place(
            loc.ttl_epoch,
            nonce,
            &aad,
            &tag,
            &mut buf.as_mut_slice()[body_start..body_start + body_len],
        )
        .map_err(|err| match err {
            OpenError::Expired => DecodeError::Expired,
            OpenError::Corrupt => DecodeError::Corrupt,
        })?;
    Ok((body_start, body_len))
}

fn decode_entry(
    mut buf: AlignedBuf,
    lead: usize,
    loc: SlotLocation,
    expected_key: &CacheKey,
    crypto: &EpochKeyRing,
) -> Result<DiskReadHit, DecodeError> {
    let (body_start, body_len) = parse_and_decrypt_outer(&mut buf, lead, loc, crypto)?;
    let raw = buf
        .as_slice()
        .get(body_start..body_start + body_len)
        .ok_or(DecodeError::Corrupt)?;

    let kind_len = usize::from(u16::from_be_bytes(raw[0..2].try_into().unwrap()));
    let object_len = usize::from(u16::from_be_bytes(raw[2..4].try_into().unwrap()));
    let replica_len = usize::from(u16::from_be_bytes(raw[4..6].try_into().unwrap()));
    let checksum_alg = raw[6];
    let checksum_len = usize::from(raw[7]);
    let range_start = u64::from_be_bytes(raw[8..16].try_into().unwrap());
    let range_end = u64::from_be_bytes(raw[16..24].try_into().unwrap());
    let object_size = u64::from_be_bytes(raw[24..32].try_into().unwrap());
    let mtime = u32::from_be_bytes(raw[32..36].try_into().unwrap());
    let cached_at = u32::from_be_bytes(raw[36..40].try_into().unwrap());
    let data_len = u32::from_be_bytes(raw[40..44].try_into().unwrap()) as usize;

    let total = INNER_HEADER_LEN
        .checked_add(checksum_len)
        .and_then(|n| n.checked_add(kind_len))
        .and_then(|n| n.checked_add(object_len))
        .and_then(|n| n.checked_add(replica_len))
        .and_then(|n| n.checked_add(data_len))
        .ok_or(DecodeError::Corrupt)?;
    if total != body_len
        || checksum_len > MAX_CHECKSUM_LEN
        || object_size > MAX_OBJECT_SIZE
        || data_len > PAGE_SIZE as usize
        || kind_len == 0
        || kind_len > ObjectKind::MAX_LEN
        || object_len == 0
        || object_len > ObjectKey::MAX_LEN
        || replica_len == 0
        || replica_len > ReplicaName::MAX_LEN
    {
        return Err(DecodeError::Corrupt);
    }

    let checksum_start = INNER_HEADER_LEN;
    let kind_start = checksum_start + checksum_len;
    let object_start = kind_start + kind_len;
    let replica_start = object_start + object_len;
    let data_start_in_body = replica_start + replica_len;

    let checksum = match (checksum_alg, &raw[checksum_start..kind_start]) {
        (CHECKSUM_ALG_NONE, []) => None,
        (CHECKSUM_ALG_CRC64NVME, bytes) => {
            let bytes: [u8; 8] = bytes.try_into().map_err(|_| DecodeError::Corrupt)?;
            Some(Checksum::Crc64Nvme(u64::from_be_bytes(bytes)))
        }
        _ => return Err(DecodeError::Corrupt),
    };

    if range_start != expected_key.range.start
        || range_end != expected_key.range.end
        || checksum != expected_key.checksum
        || &raw[kind_start..object_start] != expected_key.kind.as_bytes()
        || &raw[object_start..replica_start] != expected_key.object.as_bytes()
    {
        return Err(DecodeError::KeyMismatch);
    }

    let replica_str = std::str::from_utf8(&raw[replica_start..data_start_in_body])
        .map_err(|_| DecodeError::Corrupt)?;
    let replica = ReplicaName::new(replica_str).map_err(|_| DecodeError::Corrupt)?;

    let data_start = body_start + data_start_in_body;
    let data_end = data_start + data_len;
    let data = if data_len == 0 {
        Bytes::new()
    } else if data_len <= SMALL_READ_COPY_LIMIT && buf.len().saturating_sub(data_len) > data_len / 4
    {
        Bytes::copy_from_slice(&buf.as_slice()[data_start..data_end])
    } else {
        Bytes::from_owner(buf).slice(data_start..data_end)
    };

    Ok(DiskReadHit {
        value: CacheValue {
            replica,
            mtime,
            data,
            object_size,
            cached_at,
        },
        epoch: loc.ttl_epoch,
    })
}

fn reader_loop(shared: &DiskShared, queue: &ReadQueue) {
    while let Some(job) = queue.pop_blocking() {
        let ReadJob {
            key,
            hash128,
            loc,
            reply,
            permit,
        } = job;
        if reply.is_closed() {
            continue;
        }

        if !shared.crypto.is_epoch_live(loc.ttl_epoch) {
            shared.index.remove_if(hash128, |cur| *cur == loc);
            let _ = reply.send(Err(DiskReadOutcome::Expired));
            continue;
        }

        let region = &shared.regions[loc.region_id as usize];
        let Some(pin) = region.try_pin(loc.generation) else {
            let _ = reply.send(Err(DiskReadOutcome::Stale));
            continue;
        };

        let file_offset = u64::from(loc.region_id) * REGION_SIZE + u64::from(loc.offset);
        let aligned_start = file_offset & !(IO_ALIGN as u64 - 1);
        let lead = (file_offset - aligned_start) as usize;
        let aligned_len = aligned_read_len(loc);

        let started = Instant::now();
        let read_res = read_aligned_exact_at(&shared.file, aligned_start, aligned_len);
        let elapsed = started.elapsed();

        drop(pin);

        match read_res {
            Ok(buf) => {
                shared
                    .metrics
                    .record_io("read", aligned_len as u64, elapsed);
                match decode_entry(buf, lead, loc, &key, &shared.crypto) {
                    Ok(hit) => {
                        let _ = reply.send(Ok((hit, permit)));
                    }
                    Err(DecodeError::KeyMismatch) => {
                        let _ = reply.send(Err(DiskReadOutcome::Miss));
                    }
                    Err(DecodeError::Expired) => {
                        shared.index.remove_if(hash128, |cur| *cur == loc);
                        let _ = reply.send(Err(DiskReadOutcome::Expired));
                    }
                    Err(DecodeError::Corrupt) => {
                        shared.index.remove_if(hash128, |cur| *cur == loc);
                        warn!(
                            region = loc.region_id,
                            offset = loc.offset,
                            len = loc.len,
                            "corrupt disk cache entry; treating as miss"
                        );
                        let _ = reply.send(Err(DiskReadOutcome::Corrupt));
                    }
                }
            }
            Err(err) => {
                shared.index.remove_if(hash128, |cur| *cur == loc);
                warn!(
                    %err,
                    region = loc.region_id,
                    offset = loc.offset,
                    len = loc.len,
                    "disk cache read failed; treating as miss"
                );
                let _ = reply.send(Err(DiskReadOutcome::Error));
            }
        }
    }
}

struct StagedEntry {
    hash128: [u64; 2],
    loc: SlotLocation,
    reinserted: bool,
}

struct WriterState<'a> {
    shared: &'a DiskShared,
    staging: AlignedBuf,
    buf_len: usize,
    staged: Vec<StagedEntry>,
    active_region: u32,
    active_gen: u32,
    region_offset: u32,
    allocated_regions: usize,
    filled_ring: VecDeque<u32>,
    free_regions: VecDeque<u32>,
    region_hashes: Vec<Vec<[u64; 2]>>,
    total_region_hashes: u64,
    region_bytes: Vec<u64>,
}

impl<'a> WriterState<'a> {
    fn new(shared: &'a DiskShared) -> Self {
        let total = shared.regions.len();
        Self {
            shared,
            staging: zeroed_aligned_buf(WRITE_BUF_BYTES),
            buf_len: 0,
            staged: Vec::new(),
            active_region: 0,
            active_gen: shared.regions[0].generation(),
            region_offset: 0,
            allocated_regions: 1,
            filled_ring: VecDeque::with_capacity(total),
            free_regions: VecDeque::new(),
            region_hashes: (0..total).map(|_| Vec::new()).collect(),
            total_region_hashes: 0,
            region_bytes: vec![0; total],
        }
    }

    fn update_oldest_live_epoch(&self) {
        let oldest_region = self
            .filled_ring
            .front()
            .copied()
            .unwrap_or(self.active_region);
        let epoch = self.shared.regions[oldest_region as usize]
            .write_epoch
            .load(Ordering::Acquire);
        self.shared
            .oldest_live_epoch
            .store(epoch, Ordering::Release);
    }

    fn reclaim_oldest(&mut self, reason: DiskReclaimReason) -> Option<u32> {
        let oldest = self.filled_ring.pop_front()?;
        let region_idx = oldest as usize;
        let region = &self.shared.regions[region_idx];

        let old_gen = region.begin_reclaim_and_wait();
        let hashes = std::mem::take(&mut self.region_hashes[region_idx]);
        self.total_region_hashes -= hashes.len() as u64;
        for hash128 in hashes {
            self.shared.index.remove_if(hash128, |loc| {
                loc.region_id == oldest && loc.generation == old_gen
            });
        }
        let freed = std::mem::take(&mut self.region_bytes[region_idx]);
        if freed > 0 {
            self.shared.used_bytes.fetch_sub(freed, Ordering::Relaxed);
        }
        let next_epoch = self.shared.current_epoch.load(Ordering::Acquire);
        region.finish_reclaim(old_gen, next_epoch);
        self.shared.metrics.record_reclaim(reason);
        self.update_oldest_live_epoch();
        Some(oldest)
    }

    fn enforce_index_cap(&mut self, incoming: u64) {
        while self
            .shared
            .index
            .entry_count()
            .max(self.total_region_hashes)
            + incoming
            > self.shared.max_entries
        {
            let Some(reclaimed) = self.reclaim_oldest(DiskReclaimReason::IndexLimit) else {
                break;
            };
            self.free_regions.push_back(reclaimed);
        }
    }

    fn advance_region(&mut self) {
        self.filled_ring.push_back(self.active_region);

        let total_regions = self.shared.regions.len();
        let next_region = if let Some(region_id) = self.free_regions.pop_front() {
            region_id
        } else if self.allocated_regions < total_regions {
            let id = self.allocated_regions as u32;
            self.allocated_regions += 1;
            id
        } else {
            self.reclaim_oldest(DiskReclaimReason::Capacity)
                .expect("ring always retains at least one region")
        };

        let next_epoch = self.shared.current_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        let region = &self.shared.regions[next_region as usize];
        region.write_epoch.store(next_epoch, Ordering::Release);
        self.active_region = next_region;
        self.active_gen = region.generation();
        self.region_offset = 0;
        self.update_oldest_live_epoch();
    }

    fn flush_staging(&mut self) {
        if self.buf_len == 0 {
            return;
        }
        let aligned_len = self.buf_len.next_multiple_of(IO_ALIGN);
        // Zero tail padding so prior staging contents are never leaked on disk.
        self.staging.as_mut_slice()[self.buf_len..aligned_len].fill(0);

        let file_offset =
            u64::from(self.active_region) * REGION_SIZE + u64::from(self.region_offset);
        let started = Instant::now();
        let write_res = self
            .shared
            .file
            .write_all_at(&self.staging.as_slice()[..aligned_len], file_offset);
        let elapsed = started.elapsed();

        match write_res {
            Ok(()) => {
                self.shared
                    .metrics
                    .record_io("write", aligned_len as u64, elapsed);
                let region_idx = self.active_region as usize;
                self.region_bytes[region_idx] += aligned_len as u64;
                self.shared
                    .used_bytes
                    .fetch_add(aligned_len as u64, Ordering::Relaxed);

                self.enforce_index_cap(self.staged.len() as u64);

                for entry in self.staged.drain(..) {
                    let published = self
                        .shared
                        .index
                        .insert_if(entry.hash128, entry.loc, |cur| {
                            entry.loc.ttl_epoch >= cur.ttl_epoch
                                || self.shared.regions[cur.region_id as usize]
                                    .live_write_epoch(cur.generation)
                                    .is_none()
                        });
                    if published {
                        self.region_hashes[region_idx].push(entry.hash128);
                        self.total_region_hashes += 1;
                        self.shared.metrics.record_write(if entry.reinserted {
                            DiskWriteOutcome::Reinserted
                        } else {
                            DiskWriteOutcome::Written
                        });
                    } else {
                        self.shared
                            .metrics
                            .record_write(DiskWriteOutcome::SkippedResident);
                    }
                }
                self.region_offset += aligned_len as u32;
                self.buf_len = 0;
            }
            Err(err) => {
                warn!(
                    %err,
                    region = self.active_region,
                    offset = self.region_offset,
                    len = aligned_len,
                    "disk cache write failed; dropping batch"
                );
                for _ in self.staged.drain(..) {
                    self.shared.metrics.record_write(DiskWriteOutcome::Error);
                }
                self.buf_len = 0;
            }
        }
    }

    fn has_fresher_resident(&self, hash128: [u64; 2], ttl_epoch: u64) -> bool {
        self.shared.crypto.ttl().is_some()
            && self.shared.index.get(hash128).is_some_and(|cur| {
                cur.ttl_epoch > ttl_epoch
                    && self.shared.regions[cur.region_id as usize]
                        .live_write_epoch(cur.generation)
                        .is_some()
            })
    }

    fn stage_item(&mut self, item: &WriteItem) {
        let entry_len = item.encoded_len;
        if entry_len > WRITE_BUF_BYTES {
            debug!(entry_len, "entry exceeds write buffer; skipping disk write");
            self.shared.metrics.record_write(DiskWriteOutcome::Error);
            return;
        }
        if !self.shared.crypto.is_epoch_live(item.ttl_epoch) {
            self.shared.metrics.record_write(DiskWriteOutcome::Expired);
            return;
        }

        let max_entries_per_region = (self.shared.max_entries / 2).max(1);
        let active_entries =
            self.region_hashes[self.active_region as usize].len() + self.staged.len();
        let need_flush_for_entries =
            self.buf_len > 0 && active_entries as u64 >= max_entries_per_region;

        let need_flush_for_buf = self.buf_len > 0 && self.buf_len + entry_len > WRITE_BUF_BYTES;
        let projected_region_end = u64::from(self.region_offset)
            + (self.buf_len + entry_len).next_multiple_of(IO_ALIGN) as u64;
        let need_flush_for_region = self.buf_len > 0 && projected_region_end > REGION_SIZE;

        if need_flush_for_buf || need_flush_for_region || need_flush_for_entries {
            self.flush_staging();
        }
        if self.has_fresher_resident(item.hash128, item.ttl_epoch) {
            self.shared
                .metrics
                .record_write(DiskWriteOutcome::SkippedResident);
            return;
        }

        let single_end =
            u64::from(self.region_offset) + entry_len.next_multiple_of(IO_ALIGN) as u64;
        let region_entry_full =
            self.region_hashes[self.active_region as usize].len() as u64 >= max_entries_per_region;
        if single_end > REGION_SIZE || region_entry_full {
            self.advance_region();
        }

        let offset_in_buf = self.buf_len;
        let loc = SlotLocation {
            region_id: self.active_region,
            generation: self.active_gen,
            offset: self.region_offset + offset_in_buf as u32,
            len: entry_len as u32,
            ttl_epoch: item.ttl_epoch,
        };
        let slice = &mut self.staging.as_mut_slice()[offset_in_buf..offset_in_buf + entry_len];
        match encode_entry(slice, loc, &item.key, &item.value, &self.shared.crypto) {
            Ok(()) => {}
            Err(SealError::Expired) => {
                self.shared.metrics.record_write(DiskWriteOutcome::Expired);
                return;
            }
            Err(SealError::Failed) => {
                warn!(
                    ttl_epoch = item.ttl_epoch,
                    "failed to encrypt disk cache entry; skipping write"
                );
                self.shared.metrics.record_write(DiskWriteOutcome::Error);
                return;
            }
        }
        self.staged.push(StagedEntry {
            hash128: item.hash128,
            loc,
            reinserted: item.reinserted,
        });
        self.buf_len += entry_len;
    }
}

fn writer_loop(shared: &DiskShared, queue: &WriteQueue) {
    let _abort_on_panic = shared.crypto.ttl().map(|_| AbortOnPanic);
    let mut state = WriterState::new(shared);

    while let Some(first) = queue.pop_blocking() {
        let mut current = Some(first);
        while let Some(cmd) = current.take() {
            match cmd {
                WriteCommand::Entry(item) => state.stage_item(&item),
                #[cfg(test)]
                WriteCommand::Flush(tx) => {
                    state.flush_staging();
                    let _ = tx.send(());
                }
            }
            current = queue.try_pop();
        }

        state.flush_staging();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        os::unix::fs::FileExt,
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::{Duration, Instant},
    };

    use bytes::Bytes;
    use bytesize::ByteSize;
    use proptest::{arbitrary::any, collection, prop_assert, prop_assert_eq, proptest};
    use rstest::rstest;

    use super::{
        CHECKSUM_ALG_CRC64NVME, CHECKSUM_ALG_NONE, DecodeError, DiskCache, DiskIndex, DiskKey,
        DiskMetricsObserver, DiskReadHit, DiskReadOutcome, DiskReclaimReason, DiskShared,
        DiskWriteOutcome, ESTIMATED_INDEX_BYTES_PER_ENTRY, IO_ALIGN, MIN_INDEX_ENTRIES,
        REGION_SIZE, ReadQueue, RegionState, SlotLocation, WriteCommand, WriteItem, WriteQueue,
        WriterState, decode_entry, encode_entry, entry_encoded_len, resolve_max_index_entries,
        zeroed_aligned_buf,
    };
    use crate::{
        cache::{
            CacheKey, CacheValue, DiskCacheConfig, DiskCapacity, hash_key_128,
            memory::IdentityBuildHasher,
            ttl::{CacheClock, EpochKeyRing, SealError, Ttl, TtlPolicy},
        },
        service::PAGE_SIZE,
        types::{Checksum, ObjectKey, ObjectKind, Priority, ReplicaName},
    };

    #[derive(Default)]
    struct TestObserver {
        write_ops: AtomicU64,
        written: AtomicU64,
        skipped_resident: AtomicU64,
        reinserted: AtomicU64,
        dropped_queue_full: AtomicU64,
        write_expired: AtomicU64,
        hits: AtomicU64,
        misses: AtomicU64,
        read_expired: AtomicU64,
        corrupt: AtomicU64,
        reclaims_capacity: AtomicU64,
        reclaims_index: AtomicU64,
    }

    impl DiskMetricsObserver for TestObserver {
        fn record_io(&self, op: &'static str, _bytes: u64, _duration: Duration) {
            if op == "write" {
                self.write_ops.fetch_add(1, Ordering::Relaxed);
            }
        }

        fn record_write(&self, outcome: DiskWriteOutcome) {
            match outcome {
                DiskWriteOutcome::Written => {
                    self.written.fetch_add(1, Ordering::Relaxed);
                }
                DiskWriteOutcome::SkippedResident => {
                    self.skipped_resident.fetch_add(1, Ordering::Relaxed);
                }
                DiskWriteOutcome::Reinserted => {
                    self.reinserted.fetch_add(1, Ordering::Relaxed);
                }
                DiskWriteOutcome::DroppedQueueFull => {
                    self.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                }
                DiskWriteOutcome::Expired => {
                    self.write_expired.fetch_add(1, Ordering::Relaxed);
                }
                DiskWriteOutcome::Error => {}
            }
        }

        fn record_read(&self, outcome: DiskReadOutcome) {
            match outcome {
                DiskReadOutcome::Hit => {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                }
                DiskReadOutcome::Miss => {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                }
                DiskReadOutcome::Expired => {
                    self.read_expired.fetch_add(1, Ordering::Relaxed);
                }
                DiskReadOutcome::Corrupt => {
                    self.corrupt.fetch_add(1, Ordering::Relaxed);
                }
                DiskReadOutcome::Stale | DiskReadOutcome::Shed | DiskReadOutcome::Error => {}
            }
        }

        fn record_reclaim(&self, reason: DiskReclaimReason) {
            match reason {
                DiskReclaimReason::Capacity => {
                    self.reclaims_capacity.fetch_add(1, Ordering::Relaxed);
                }
                DiskReclaimReason::IndexLimit => {
                    self.reclaims_index.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn make_entry(id: u64, data_len: usize) -> (CacheKey, CacheValue) {
        let key = CacheKey {
            kind: ObjectKind::new("segments").unwrap(),
            object: ObjectKey::new(format!("obj-{id}")).unwrap(),
            range: 0..data_len.max(1) as u64,
            checksum: None,
        };
        let value = CacheValue {
            replica: ReplicaName::new("bucket-a").unwrap(),
            mtime: 1_700_000_000,
            data: Bytes::from(vec![(id & 0xFF) as u8; data_len]),
            object_size: data_len as u64,
            cached_at: 1_700_000_123,
        };
        (key, value)
    }

    #[tokio::test]
    async fn full_pages_fit_four_per_region_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let disk = DiskCache::open(
            &DiskCacheConfig {
                path: dir.path().to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                index_memory: None,
            },
            256 * 1024 * 1024,
            false,
            None,
            obs.clone(),
        )
        .unwrap();

        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        let pages: Vec<_> = (0..4u64)
            .map(|id| {
                let key = CacheKey {
                    kind: ObjectKind::new("k".repeat(64)).unwrap(),
                    object: ObjectKey::new("o".repeat(1024)).unwrap(),
                    range: id * PAGE_SIZE..(id + 1) * PAGE_SIZE,
                    checksum: None,
                };
                let value = CacheValue {
                    replica: ReplicaName::new("r".repeat(64)).unwrap(),
                    mtime: 1_700_000_000,
                    data: Bytes::from(vec![id as u8; PAGE_SIZE as usize]),
                    object_size: 4 * PAGE_SIZE,
                    cached_at: 1_700_000_000,
                };
                (key, value)
            })
            .collect();

        for (key, value) in &pages {
            disk.enqueue_evicted(key.clone(), hash_key_128(key), value.clone(), 0, false);
        }
        disk.flush().await;

        assert_eq!(obs.written.load(Ordering::Relaxed), 4);
        assert_eq!(obs.reclaims_capacity.load(Ordering::Relaxed), 0);
        assert!(disk.stats().used_bytes <= REGION_SIZE);

        for (key, expected) in &pages {
            let actual = disk
                .read(Priority::Normal, key.clone(), hash_key_128(key))
                .await
                .expect("disk hit for full page");
            assert_eq!(&actual.value, expected);
        }
    }

    #[test]
    fn packed_small_entries_batch_tightly_and_second_chance_skips_fresh_rewrites() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let file = tempfile::tempfile_in(dir.path()).unwrap();
        let regions = (0..4)
            .map(|_| Arc::new(RegionState::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        regions[0].write_epoch.store(1, Ordering::Release);
        let shared = Arc::new(DiskShared {
            file,
            index: DiskIndex::new(),
            regions,
            current_epoch: AtomicU64::new(1),
            oldest_live_epoch: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            max_entries: 1000,
            crypto: EpochKeyRing::new(None).unwrap(),
            metrics: obs.clone(),
        });

        let entries: Vec<_> = (0..200u64)
            .map(|i| make_entry(i, 4096 + (i as usize % 512)))
            .collect();
        let mut writer = WriterState::new(&shared);
        for (key, value) in &entries {
            let item = WriteItem {
                encoded_len: entry_encoded_len(key, value),
                hash128: hash_key_128(key),
                key: key.clone(),
                value: value.clone(),
                ttl_epoch: 0,
                reinserted: false,
            };
            writer.stage_item(&item);
        }
        writer.flush_staging();

        let used_bytes = shared.used_bytes.load(Ordering::Relaxed);
        assert_eq!(shared.index.entry_count(), 200);
        // Packed back-to-back, 200 x ~4.4 KiB fits in one write (~900 KiB; per-entry 8 KiB padding
        // would exceed 1.6 MiB).
        assert_eq!(obs.write_ops.load(Ordering::Relaxed), 1);
        assert!(used_bytes < 1_000_000, "used={used_bytes}");

        for (key, expected) in [&entries[0], &entries[199]] {
            let loc = shared.index.get(hash_key_128(key)).expect("indexed");
            let file_offset = u64::from(loc.region_id) * REGION_SIZE + u64::from(loc.offset);
            let aligned_start = file_offset & !(IO_ALIGN as u64 - 1);
            let lead = (file_offset - aligned_start) as usize;
            let buf = super::read_aligned_exact_at(
                &shared.file,
                aligned_start,
                super::aligned_read_len(loc),
            )
            .unwrap();
            let decoded = decode_entry(buf, lead, loc, key, &shared.crypto)
                .ok()
                .unwrap();
            assert_eq!(&decoded.value, expected);
        }

        let disk = DiskCache {
            shared,
            write_queue: Arc::new(WriteQueue::new(super::WRITE_QUEUE_MAX_BYTES)),
            read_queue: Arc::new(ReadQueue::new(4, 0, u64::MAX, 0)),
            workers: Vec::new(),
        };
        disk.enqueue_evicted(
            entries[0].0.clone(),
            hash_key_128(&entries[0].0),
            entries[0].1.clone(),
            0,
            false,
        );
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 0);
        assert!(disk.write_queue.try_pop().is_none());
    }

    #[tokio::test]
    async fn ring_wraparound_reclaims_oldest_and_reinserts_entries_in_oldest_quarter() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let disk = DiskCache::open(
            &DiskCacheConfig {
                path: dir.path().to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(4 * REGION_SIZE)),
                index_memory: None,
            },
            256 * 1024 * 1024,
            false,
            None,
            obs.clone(),
        )
        .unwrap();

        let (hot_key, hot_val) = make_entry(0, PAGE_SIZE as usize);
        disk.enqueue_evicted(
            hot_key.clone(),
            hash_key_128(&hot_key),
            hot_val.clone(),
            0,
            false,
        );
        for i in 1..4u64 {
            let (k, v) = make_entry(i, PAGE_SIZE as usize);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        disk.flush().await;

        assert_eq!(
            disk.read(Priority::Normal, hot_key.clone(), hash_key_128(&hot_key))
                .await
                .expect("hot key readable in region 0")
                .value,
            hot_val
        );

        // At 50% capacity (2 of 4 regions), re-evicting hot_key skips during cold warmup.
        for i in 4..8u64 {
            let (k, v) = make_entry(i, PAGE_SIZE as usize);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        disk.flush().await;
        disk.enqueue_evicted(
            hot_key.clone(),
            hash_key_128(&hot_key),
            hot_val.clone(),
            0,
            false,
        );
        disk.flush().await;
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 0);

        // Reaching >= 75% capacity activates oldest-quarter second-chance reinsertion.
        for i in 8..13u64 {
            let (k, v) = make_entry(i, PAGE_SIZE as usize);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
            if i == 11 {
                disk.flush().await;
            }
        }
        disk.flush().await;

        disk.enqueue_evicted(
            hot_key.clone(),
            hash_key_128(&hot_key),
            hot_val.clone(),
            0,
            false,
        );
        disk.flush().await;
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 1);

        for i in 13..18u64 {
            let (k, v) = make_entry(i, PAGE_SIZE as usize);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
            if i == 15 {
                disk.flush().await;
            }
        }
        disk.flush().await;
        assert!(obs.reclaims_capacity.load(Ordering::Relaxed) >= 1);

        let (evicted_key, _) = make_entry(1, PAGE_SIZE as usize);
        assert!(
            disk.read(
                Priority::Normal,
                evicted_key.clone(),
                hash_key_128(&evicted_key)
            )
            .await
            .is_none()
        );
        let survived = disk
            .read(Priority::Normal, hot_key.clone(), hash_key_128(&hot_key))
            .await
            .expect("reinserted hot key survived region 0 reclaim");
        assert_eq!(survived.value, hot_val);
    }

    #[tokio::test]
    async fn index_cap_reclaims_oldest_region_and_supports_second_chance_reinsertion() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        // max_entries = 40 -> max_entries_per_region = 20 across a 4-region ring.
        let disk = DiskCache::open(
            &DiskCacheConfig {
                path: dir.path().to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(4 * REGION_SIZE)),
                index_memory: Some(ByteSize::b(40 * ESTIMATED_INDEX_BYTES_PER_ENTRY)),
            },
            256 * 1024 * 1024,
            false,
            None,
            obs.clone(),
        )
        .unwrap();

        for i in 0..30u64 {
            let (k, v) = make_entry(i, 512);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        disk.flush().await;
        assert_eq!(obs.reclaims_index.load(Ordering::Relaxed), 0);

        // Under index pressure the live ring spans only 2 epochs: region 0 is in the oldest 25%
        // of the live span (reinserted), while region 1 is fresh (skipped).
        let (hot_key, hot_val) = make_entry(0, 512);
        disk.enqueue_evicted(
            hot_key.clone(),
            hash_key_128(&hot_key),
            hot_val.clone(),
            0,
            false,
        );
        let (fresh_key, fresh_val) = make_entry(25, 512);
        disk.enqueue_evicted(
            fresh_key.clone(),
            hash_key_128(&fresh_key),
            fresh_val,
            0,
            false,
        );
        disk.flush().await;
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 1);
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 1);

        // Push 20 more entries: 9 finish region 1 (where hot_key was reinserted), then region 2
        // triggers IndexLimit reclaim of region 0 without yet reclaiming region 1.
        for i in 30..50u64 {
            let (k, v) = make_entry(i, 512);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        disk.flush().await;

        assert_eq!(obs.reclaims_index.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reclaims_capacity.load(Ordering::Relaxed), 0);
        assert!(disk.stats().entries <= 40);

        let (evicted_k, _) = make_entry(1, 512);
        assert!(
            disk.read(
                Priority::Normal,
                evicted_k.clone(),
                hash_key_128(&evicted_k)
            )
            .await
            .is_none()
        );
        assert_eq!(
            disk.read(Priority::Normal, hot_key.clone(), hash_key_128(&hot_key))
                .await
                .expect("reinserted entry survives IndexLimit reclaim")
                .value,
            hot_val
        );
        let (recent_k, recent_v) = make_entry(49, 512);
        assert_eq!(
            disk.read(Priority::Normal, recent_k.clone(), hash_key_128(&recent_k))
                .await
                .expect("recent entry remains readable")
                .value,
            recent_v
        );
    }

    #[test]
    fn duplicate_physical_writes_stay_bounded_under_index_cap() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let file = tempfile::tempfile_in(dir.path()).unwrap();
        let regions = (0..4)
            .map(|_| Arc::new(RegionState::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        regions[0].write_epoch.store(1, Ordering::Release);
        let shared = DiskShared {
            file,
            index: DiskIndex::new(),
            regions,
            current_epoch: AtomicU64::new(1),
            oldest_live_epoch: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            max_entries: 40,
            crypto: EpochKeyRing::new(None).unwrap(),
            metrics: obs.clone(),
        };

        let mut writer = WriterState::new(&shared);
        let (dup_k, dup_v) = make_entry(999, 512);
        let dup_item = WriteItem {
            encoded_len: entry_encoded_len(&dup_k, &dup_v),
            hash128: hash_key_128(&dup_k),
            key: dup_k,
            value: dup_v,
            ttl_epoch: 0,
            reinserted: false,
        };
        for _ in 0..60 {
            writer.stage_item(&dup_item);
        }
        writer.flush_staging();

        assert_eq!(shared.index.entry_count(), 1);
        assert!(writer.total_region_hashes <= 40);
        assert!(obs.reclaims_index.load(Ordering::Relaxed) >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_and_ring_wraparound_never_corrupt() {
        use std::sync::atomic::AtomicBool;

        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let disk = Arc::new(
            DiskCache::open(
                &DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                },
                256 * 1024 * 1024,
                true,
                None,
                obs.clone(),
            )
            .unwrap(),
        );

        // Seed initial entries so concurrent readers observe real hits from the start.
        for id in 0..8u64 {
            let (k, v) = make_entry(id, 4 * 1024 * 1024);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        disk.flush().await;

        let stop = Arc::new(AtomicBool::new(false));
        let post_reclaim_hits = Arc::new(AtomicU64::new(0));
        let reader_tasks: Vec<_> = (0..4u64)
            .map(|worker| {
                let disk = Arc::clone(&disk);
                let obs = Arc::clone(&obs);
                let stop = Arc::clone(&stop);
                let post_reclaim_hits = Arc::clone(&post_reclaim_hits);
                tokio::spawn(async move {
                    let priority = if worker % 2 == 0 {
                        Priority::High
                    } else {
                        Priority::Normal
                    };
                    let mut round = 0u64;
                    while !stop.load(Ordering::Acquire) {
                        let id = (round * 4 + worker) % 64;
                        round += 1;
                        let (k, expected) = make_entry(id, 4 * 1024 * 1024);
                        if let Some(actual) = disk.read(priority, k.clone(), hash_key_128(&k)).await
                        {
                            assert_eq!(actual.value, expected);
                            if obs.reclaims_capacity.load(Ordering::Relaxed) >= 1 {
                                post_reclaim_hits.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                })
            })
            .collect();

        // Write 64 distinct 4 MiB entries (~256 MiB) to wrap the 3-region (~192 MiB) ring while
        // readers run continuously across reclamation.
        for id in 8..64u64 {
            let (k, v) = make_entry(id, 4 * 1024 * 1024);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
            if id % 8 == 7 {
                disk.flush().await;
            }
        }
        disk.flush().await;

        let deadline = Instant::now() + Duration::from_secs(10);
        while post_reclaim_hits.load(Ordering::Relaxed) == 0 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for post-reclaim hits"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        stop.store(true, Ordering::Release);

        for task in reader_tasks {
            task.await.unwrap();
        }
        assert!(obs.hits.load(Ordering::Relaxed) > 0);
        assert!(post_reclaim_hits.load(Ordering::Relaxed) > 0);
        assert_eq!(obs.corrupt.load(Ordering::Relaxed), 0);
        assert!(obs.reclaims_capacity.load(Ordering::Relaxed) >= 1);
    }

    #[test]
    fn region_reclaim_waits_for_active_pin_and_bumps_generation() {
        use std::sync::{Barrier, atomic::AtomicBool};

        let region = Arc::new(RegionState::new());
        let pin = region.try_pin(1).expect("initial pin");
        let reclaim_started = Arc::new(Barrier::new(2));
        let reclaim_done = Arc::new(AtomicBool::new(false));

        let reclaimer = std::thread::spawn({
            let region = Arc::clone(&region);
            let reclaim_started = Arc::clone(&reclaim_started);
            let reclaim_done = Arc::clone(&reclaim_done);
            move || {
                reclaim_started.wait();
                let old_gen = region.begin_reclaim_and_wait();
                reclaim_done.store(true, Ordering::Release);
                region.finish_reclaim(old_gen, 2)
            }
        });

        reclaim_started.wait();
        // Wait until RECLAIMING_BIT is observed via try_pin returning None.
        while region.try_pin(1).is_some() {
            std::thread::yield_now();
        }
        assert!(
            !reclaim_done.load(Ordering::Acquire),
            "reclaim must wait while pin is held"
        );
        assert_eq!(region.live_write_epoch(1), None);
        drop(pin);

        let next_gen = reclaimer.join().unwrap();
        assert!(reclaim_done.load(Ordering::Acquire));
        assert_eq!(next_gen, 2);
        assert_eq!(region.live_write_epoch(1), None);
        assert_eq!(region.live_write_epoch(2), Some(2));
        assert!(region.try_pin(1).is_none());
        assert!(region.try_pin(2).is_some());
    }

    #[test]
    fn disk_index_shards_independently_of_hashmap_probe_hash() {
        use std::hash::BuildHasher;

        let builder = IdentityBuildHasher::default();
        // Fixed hash128[0] with varying hash128[1] spreads across all 64 shards while keeping
        // full 64-bit entropy in the per-shard HashMap hash.
        let mut shards = std::collections::HashSet::new();
        for hi in 0..64u64 {
            let h = [0xDEAD_BEEF_CAFE_BABEu64, hi];
            shards.insert(DiskIndex::shard_idx(h));
            assert_eq!(builder.hash_one(DiskKey(h)), h[0]);
        }
        assert_eq!(shards.len(), 64);
    }

    #[rstest]
    #[case::small_padded_detaches(256, false)]
    #[case::tight_4k_zero_copy(3800, true)]
    #[case::large_zero_copy(128 * 1024, true)]
    fn decode_entry_detach_and_zero_copy(
        #[case] payload_len: usize,
        #[case] expect_zero_copy: bool,
    ) {
        let ring = EpochKeyRing::new(None).unwrap();
        let (key, val) = make_entry(1, payload_len);
        let len = entry_encoded_len(&key, &val);
        let aligned = len.next_multiple_of(IO_ALIGN);
        let mut buf = zeroed_aligned_buf(aligned);
        let loc = SlotLocation {
            region_id: 0,
            generation: 1,
            offset: 0,
            len: len as u32,
            ttl_epoch: 0,
        };
        encode_entry(&mut buf.as_mut_slice()[..len], loc, &key, &val, &ring).expect("encode");

        let expected_in_buf_addr = buf.as_slice().as_ptr() as usize + (len - payload_len);
        let decoded = decode_entry(buf, 0, loc, &key, &ring).ok().expect("decode");
        assert_eq!(decoded.value, val);
        assert_eq!(
            decoded.value.data.as_ptr() as usize == expected_in_buf_addr,
            expect_zero_copy,
            "payload_len={payload_len}"
        );
    }

    #[rstest]
    #[case::small_ram_hits_floor(64 * 1024 * 1024, None, Some(MIN_INDEX_ENTRIES))]
    #[case::large_ram_uses_four_percent(
        8 * 1024 * 1024 * 1024,
        None,
        Some(((8 * 1024 * 1024 * 1024u64 * 4) / 100) / ESTIMATED_INDEX_BYTES_PER_ENTRY)
    )]
    #[case::explicit_single_entry(
        8 * 1024 * 1024 * 1024,
        Some(ESTIMATED_INDEX_BYTES_PER_ENTRY),
        Some(1)
    )]
    #[case::explicit_override(
        8 * 1024 * 1024 * 1024,
        Some(1000 * ESTIMATED_INDEX_BYTES_PER_ENTRY),
        Some(1000)
    )]
    #[case::explicit_zero_rejected(8 * 1024 * 1024 * 1024, Some(0), None)]
    #[case::explicit_below_one_entry_rejected(
        8 * 1024 * 1024 * 1024,
        Some(ESTIMATED_INDEX_BYTES_PER_ENTRY - 1),
        None
    )]
    fn resolve_max_index_entries_cases(
        #[case] memory_size: u64,
        #[case] index_memory: Option<u64>,
        #[case] expected: Option<u64>,
    ) {
        let res = resolve_max_index_entries(memory_size, index_memory);
        match expected {
            Some(entries) => assert_eq!(res.unwrap(), entries),
            None => assert!(
                res.unwrap_err()
                    .to_string()
                    .contains("at least one index entry")
            ),
        }
    }

    #[rstest]
    #[case::no_ttl(None)]
    #[case::with_ttl(Some(Duration::from_hours(24)))]
    #[tokio::test]
    async fn corrupt_entry_is_evicted_from_index_and_repaired_on_rewrite(
        #[case] ttl: Option<Duration>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, _now_ms) = CacheClock::manual(0);
        let disk = DiskCache::open(
            &DiskCacheConfig {
                path: dir.path().to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                index_memory: None,
            },
            256 * 1024 * 1024,
            false,
            ttl.map(|d| Ttl::new(TtlPolicy::new(d).unwrap(), clock)),
            obs.clone(),
        )
        .unwrap();

        let (key, mut val) = make_entry(7, 8192);
        let secret = b"CONFIDENTIAL-DISK-PAYLOAD-MARKER-7777";
        val.data = Bytes::from_static(secret);
        let hash128 = hash_key_128(&key);
        disk.enqueue_evicted(key.clone(), hash128, val.clone(), 0, false);
        disk.flush().await;
        assert_raw_disk_hides_plaintext(
            &disk,
            &[key.kind.as_bytes(), key.object.as_bytes(), secret],
        );
        assert_eq!(
            disk.read(Priority::Normal, key.clone(), hash128)
                .await
                .expect("initial hit")
                .value,
            val
        );

        let stale_loc = disk
            .shared
            .index
            .get(hash128)
            .expect("indexed before corrupt");
        // Use a 4 KiB-aligned read/write so corruption injection works under O_DIRECT on Linux.
        let mut block = zeroed_aligned_buf(IO_ALIGN);
        disk.shared
            .file
            .read_exact_at(block.as_mut_slice(), 0)
            .unwrap();
        block.as_mut_slice()[128] ^= 0xFF;
        disk.shared.file.write_all_at(block.as_slice(), 0).unwrap();
        assert!(
            disk.read(Priority::Normal, key.clone(), hash128)
                .await
                .is_none()
        );
        assert_eq!(obs.corrupt.load(Ordering::Relaxed), 1);
        assert_eq!(obs.read_expired.load(Ordering::Relaxed), 0);

        disk.enqueue_evicted(key.clone(), hash128, val.clone(), 0, false);
        disk.flush().await;

        // A delayed corrupt report for the old offset must not evict the repaired entry in the
        // same region and generation.
        disk.shared
            .index
            .remove_if(hash128, |cur| *cur == stale_loc);
        assert_eq!(
            disk.read(Priority::Normal, key.clone(), hash128)
                .await
                .expect("repaired entry readable after corrupt eviction")
                .value,
            val
        );
    }

    #[test]
    fn read_queue_byte_cap_covers_undrained_completions_and_high_reserve() {
        // 3 * 4 KiB total cap with 1 * 4 KiB reserved for High -> Normal caps at 2 * 4 KiB.
        let queue = Arc::new(ReadQueue::new(16, 4, 3 * IO_ALIGN as u64, IO_ALIGN as u64));
        let loc = SlotLocation {
            region_id: 0,
            generation: 1,
            offset: 0,
            len: 64,
            ttl_epoch: 0,
        };
        let enqueue = |priority, id| {
            let (key, val) = make_entry(id, 64);
            let h = hash_key_128(&key);
            (queue.try_enqueue(priority, Arc::new(key), h, loc), val)
        };

        let (rx1, val1) = enqueue(Priority::Normal, 1);
        let mut rx1 = rx1.expect("first normal fits");
        let (rx2, val2) = enqueue(Priority::Normal, 2);
        let rx2 = rx2.expect("second normal fits");
        assert!(enqueue(Priority::Normal, 3).0.is_none());

        // Dequeue both normal jobs and send completed payloads without draining rx1/rx2:
        // byte budget remains occupied until the caller receives or drops the oneshot.
        let job1 = queue.pop_blocking().unwrap();
        job1.reply
            .send(Ok((
                DiskReadHit {
                    value: val1,
                    epoch: 0,
                },
                job1.permit,
            )))
            .ok()
            .unwrap();
        let job2 = queue.pop_blocking().unwrap();
        job2.reply
            .send(Ok((
                DiskReadHit {
                    value: val2,
                    epoch: 0,
                },
                job2.permit,
            )))
            .ok()
            .unwrap();
        assert!(enqueue(Priority::Normal, 4).0.is_none());

        // High still has its 4 KiB reserve available even while Normal's undrained completions fill
        // Normal's cap, then total cap blocks another High.
        let (rx_high, _) = enqueue(Priority::High, 5);
        let rx_high = rx_high.expect("high uses reserved byte headroom");
        assert!(enqueue(Priority::High, 6).0.is_none());

        // Draining rx1 releases its permit and restores room for another Normal read.
        let (_v1, permit1) = rx1.try_recv().unwrap().unwrap();
        drop(permit1);
        let (rx_normal_again, _) = enqueue(Priority::Normal, 7);
        assert!(rx_normal_again.is_some());

        // Dropping rx2 (simulating cancellation/timeout) also releases its permit cleanly, and
        // closing the queue drops remaining queued permits without deadlocking.
        drop(rx2);
        drop(rx_high);
        queue.close();
        let state = queue.state.lock();
        assert_eq!(state.inflight_normal_bytes, 0);
        assert_eq!(state.inflight_high_bytes, 0);
    }

    #[test]
    fn enqueue_evicted_reserves_upper_write_queue_half_for_main_and_reinserts() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let file = tempfile::tempfile_in(dir.path()).unwrap();
        let regions = (0..4)
            .map(|_| Arc::new(RegionState::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        regions[0].write_epoch.store(1, Ordering::Release);

        // Make all test entries identical in queued size so 4 items fill 100% and 2 fill 50%.
        let (reinsert_k, reinsert_v) = make_entry(10, 512);
        let item_len = entry_encoded_len(&reinsert_k, &reinsert_v) as u64;
        let item_charge = item_len + size_of::<WriteCommand>() as u64;

        let shared = Arc::new(DiskShared {
            file,
            index: DiskIndex::new(),
            regions,
            current_epoch: AtomicU64::new(5),
            oldest_live_epoch: AtomicU64::new(1),
            used_bytes: AtomicU64::new(3 * REGION_SIZE),
            max_entries: 100,
            crypto: EpochKeyRing::new(None).unwrap(),
            metrics: obs.clone(),
        });
        shared.index.insert_if(
            hash_key_128(&reinsert_k),
            SlotLocation {
                region_id: 0,
                generation: 1,
                offset: 0,
                len: item_len as u32,
                ttl_epoch: 0,
            },
            |_| true,
        );

        let disk = DiskCache {
            shared,
            write_queue: Arc::new(WriteQueue::new(4 * item_charge)),
            read_queue: Arc::new(ReadQueue::new(4, 0, u64::MAX, 0)),
            workers: Vec::new(),
        };

        // Two small-queue evictions fill the unprotected 50% cap; a third is dropped.
        for id in [11u64, 12] {
            let (k, v) = make_entry(id, 512);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, 0, false);
        }
        assert_eq!(obs.dropped_queue_full.load(Ordering::Relaxed), 0);

        let (dropped_small_k, dropped_small_v) = make_entry(13, 512);
        disk.enqueue_evicted(
            dropped_small_k.clone(),
            hash_key_128(&dropped_small_k),
            dropped_small_v,
            0,
            false,
        );
        assert_eq!(obs.dropped_queue_full.load(Ordering::Relaxed), 1);

        // A main eviction and an oldest-quarter reinsert (even with from_main=false) both fit in
        // the reserved upper half, then a further main eviction drops at 100%.
        let (main_k, main_v) = make_entry(14, 512);
        disk.enqueue_evicted(main_k.clone(), hash_key_128(&main_k), main_v, 0, true);
        disk.enqueue_evicted(
            reinsert_k.clone(),
            hash_key_128(&reinsert_k),
            reinsert_v,
            0,
            false,
        );
        assert_eq!(obs.dropped_queue_full.load(Ordering::Relaxed), 1);

        let (overflow_main_k, overflow_main_v) = make_entry(15, 512);
        disk.enqueue_evicted(
            overflow_main_k.clone(),
            hash_key_128(&overflow_main_k),
            overflow_main_v,
            0,
            true,
        );
        assert_eq!(obs.dropped_queue_full.load(Ordering::Relaxed), 2);

        let mut queued = Vec::new();
        while let Some(WriteCommand::Entry(item)) = disk.write_queue.try_pop() {
            queued.push((item.key.object.to_string(), item.reinserted));
        }
        assert_eq!(
            queued,
            vec![
                ("obj-11".to_owned(), false),
                ("obj-12".to_owned(), false),
                ("obj-14".to_owned(), false),
                ("obj-10".to_owned(), true),
            ]
        );
    }

    proptest! {
        #[test]
        fn prop_write_queue_reserves_upper_half_for_protected_items(
            max_bytes in 256u64..=3072,
            ops in collection::vec((0u8..3, 60usize..=400), 1..200),
        ) {
            let queue = WriteQueue::new(max_bytes);
            let mut model_queue = VecDeque::<(u64, usize, u64)>::new();
            let mut model_bytes = 0u64;
            let mut next_id = 0u64;

            for (op, item_len) in ops {
                match op {
                    0 | 1 => {
                        let protected = op == 1;
                        next_id += 1;
                        let (key, value) = make_entry(next_id, 1);
                        let item = WriteItem {
                            hash128: hash_key_128(&key),
                            key,
                            value,
                            ttl_epoch: 0,
                            reinserted: false,
                            encoded_len: item_len,
                        };
                        let charged = item_len as u64 + size_of::<WriteCommand>() as u64;
                        let limit = if protected { max_bytes } else { max_bytes / 2 };
                        let expected_ok = model_queue.is_empty()
                            || model_bytes.saturating_add(charged) <= limit;
                        prop_assert_eq!(queue.try_push(item, protected), expected_ok);
                        if expected_ok {
                            model_bytes += charged;
                            model_queue.push_back((next_id, item_len, charged));
                        }
                    }
                    _ => {
                        let expected = model_queue.pop_front();
                        match (queue.try_pop(), expected) {
                            (
                                Some(WriteCommand::Entry(item)),
                                Some((expected_id, expected_len, expected_charged)),
                            ) => {
                                model_bytes -= expected_charged;
                                prop_assert_eq!(&*item.key.object, format!("obj-{expected_id}"));
                                prop_assert_eq!(item.encoded_len, expected_len);
                            }
                            (None, None) => {}
                            (actual, expected) => {
                                prop_assert!(
                                    false,
                                    "pop mismatch: actual={} expected={expected:?}",
                                    actual.is_some()
                                );
                            }
                        }
                    }
                }
                prop_assert_eq!(queue.state.lock().queued_bytes, model_bytes);
            }

            while let Some((expected_id, expected_len, expected_charged)) = model_queue.pop_front() {
                let Some(WriteCommand::Entry(item)) = queue.try_pop() else {
                    prop_assert!(false, "expected queued entry");
                    unreachable!();
                };
                model_bytes -= expected_charged;
                prop_assert_eq!(&*item.key.object, format!("obj-{expected_id}"));
                prop_assert_eq!(item.encoded_len, expected_len);
                prop_assert_eq!(queue.state.lock().queued_bytes, model_bytes);
            }
            prop_assert!(queue.try_pop().is_none());
            prop_assert_eq!(model_bytes, 0);
            prop_assert_eq!(queue.state.lock().queued_bytes, 0);

            queue.close();
            let (key, value) = make_entry(next_id + 1, 1);
            let item = WriteItem {
                hash128: hash_key_128(&key),
                key,
                value,
                ttl_epoch: 0,
                reinserted: false,
                encoded_len: 64,
            };
            prop_assert!(!queue.try_push(item, true));
        }

        #[test]
        fn prop_read_queue_prioritizes_high_and_enforces_reserve(
            max_len in 1usize..=16,
            reserve_high in 0usize..=8,
            ops in collection::vec(0u8..3, 1..200),
        ) {
            let queue = Arc::new(ReadQueue::new(max_len, reserve_high, u64::MAX, 0));
            let normal_max = max_len.saturating_sub(reserve_high).max(1);
            let mut model_high = VecDeque::new();
            let mut model_normal = VecDeque::new();
            let mut model_high_streak = 0usize;
            let mut next_id = 0u64;

            let pop_model =
                |high: &mut VecDeque<u64>, normal: &mut VecDeque<u64>, streak: &mut usize| {
                    if !normal.is_empty()
                        && (high.is_empty() || *streak >= super::HIGH_BURST_BEFORE_NORMAL)
                    {
                        *streak = 0;
                        normal.pop_front()
                    } else if let Some(id) = high.pop_front() {
                        if normal.is_empty() {
                            *streak = 0;
                        } else {
                            *streak += 1;
                        }
                        Some(id)
                    } else {
                        None
                    }
                };

            let loc = SlotLocation {
                region_id: 0,
                generation: 1,
                offset: 0,
                len: 64,
                ttl_epoch: 0,
            };

            for op in ops {
                match op {
                    0 => {
                        next_id += 1;
                        let (key, _) = make_entry(next_id, 64);
                        let hash128 = hash_key_128(&key);
                        let expected_ok = model_high.len() + model_normal.len() < max_len
                            && model_normal.len() < normal_max;
                        prop_assert_eq!(
                            queue
                                .try_enqueue(Priority::Normal, Arc::new(key), hash128, loc)
                                .is_some(),
                            expected_ok
                        );
                        if expected_ok {
                            model_normal.push_back(next_id);
                        }
                    }
                    1 => {
                        next_id += 1;
                        let (key, _) = make_entry(next_id, 64);
                        let hash128 = hash_key_128(&key);
                        let expected_ok = model_high.len() + model_normal.len() < max_len;
                        prop_assert_eq!(
                            queue
                                .try_enqueue(Priority::High, Arc::new(key), hash128, loc)
                                .is_some(),
                            expected_ok
                        );
                        if expected_ok {
                            model_high.push_back(next_id);
                        }
                    }
                    _ => {
                        if let Some(expected_id) =
                            pop_model(&mut model_high, &mut model_normal, &mut model_high_streak)
                        {
                            let popped = queue.pop_blocking().unwrap();
                            prop_assert_eq!(&*popped.key.object, format!("obj-{expected_id}"));
                        }
                    }
                }
            }

            while let Some(expected_id) =
                pop_model(&mut model_high, &mut model_normal, &mut model_high_streak)
            {
                let popped = queue.pop_blocking().unwrap();
                prop_assert_eq!(&*popped.key.object, format!("obj-{expected_id}"));
            }
            let state = queue.state.lock();
            prop_assert_eq!(state.inflight_high_bytes, 0);
            prop_assert_eq!(state.inflight_normal_bytes, 0);
        }

        #[test]
        fn prop_disk_entry_roundtrip_and_tamper_detection(
            kind in "[a-z0-9.-]{1,64}",
            object in "[a-zA-Z0-9/_.-]{1,1024}",
            replica in "[a-z0-9.-]{1,64}",
            start in any::<u64>(),
            end in any::<u64>(),
            crc in any::<Option<u64>>(),
            object_size in 0u64..=crate::service::MAX_OBJECT_SIZE,
            mtime in any::<u32>(),
            cached_at in any::<u32>(),
            data in collection::vec(any::<u8>(), 0..5000),
            lead in 0usize..4096,
            generation in 1u32..=u32::MAX,
            region_id in 0u32..16,
            with_ttl in any::<bool>(),
            corrupt_pos in any::<usize>(),
            corrupt_bit in 0u8..8,
        ) {
            let (clock, _now) = CacheClock::manual(10_000_000);
            let ttl = with_ttl.then(|| Ttl::new(TtlPolicy::new(Duration::from_hours(24)).unwrap(), clock));
            let epoch = ttl.as_ref().map_or(0, Ttl::current_epoch);
            let ring = EpochKeyRing::new(ttl).unwrap();
            let checksum = crc.map(Checksum::Crc64Nvme);
            let key = CacheKey {
                kind: ObjectKind::new(kind).unwrap(),
                object: ObjectKey::new(object).unwrap(),
                range: start..end,
                checksum,
            };
            let value = CacheValue {
                replica: ReplicaName::new(replica).unwrap(),
                mtime,
                data: Bytes::from(data),
                object_size,
                cached_at,
            };
            let entry_len = entry_encoded_len(&key, &value);
            let aligned_len = (lead + entry_len).next_multiple_of(IO_ALIGN);
            let mut buf = zeroed_aligned_buf(aligned_len);
            let loc = SlotLocation {
                region_id,
                generation,
                offset: lead as u32,
                len: entry_len as u32,
                ttl_epoch: epoch,
            };
            encode_entry(
                &mut buf.as_mut_slice()[lead..lead + entry_len],
                loc,
                &key,
                &value,
                &ring,
            )
            .expect("encrypt");

            let mut wrong_key = key.clone();
            wrong_key.range.end = end.wrapping_add(1);
            prop_assert!(matches!(
                decode_entry(buf.clone(), lead, loc, &wrong_key, &ring),
                Err(DecodeError::KeyMismatch)
            ));

            let mut wrong_crc_key = key.clone();
            wrong_crc_key.checksum = match checksum {
                None => Some(Checksum::Crc64Nvme(0)),
                Some(Checksum::Crc64Nvme(value)) => Some(Checksum::Crc64Nvme(value.wrapping_add(1))),
                Some(_) => unreachable!(),
            };
            prop_assert!(matches!(
                decode_entry(buf.clone(), lead, loc, &wrong_crc_key, &ring),
                Err(DecodeError::KeyMismatch)
            ));

            let mut corrupt_buf = buf.clone();
            corrupt_buf.as_mut_slice()[lead + (corrupt_pos % entry_len)] ^= 1u8 << corrupt_bit;
            prop_assert!(matches!(
                decode_entry(corrupt_buf, lead, loc, &key, &ring),
                Err(DecodeError::Corrupt)
            ));

            let mut moved_loc = loc;
            moved_loc.offset = loc.offset.wrapping_add(IO_ALIGN as u32);
            prop_assert!(matches!(
                decode_entry(buf.clone(), lead, moved_loc, &key, &ring),
                Err(DecodeError::Corrupt)
            ));

            let decoded = decode_entry(buf, lead, loc, &key, &ring)
                .ok()
                .expect("decrypt roundtrip");
            prop_assert_eq!(decoded.value, value);
            prop_assert_eq!(decoded.epoch, epoch);
        }
    }

    fn assert_raw_disk_hides_plaintext(disk: &DiskCache, needles: &[&[u8]]) {
        let used = (disk.stats().used_bytes as usize).next_multiple_of(IO_ALIGN);
        let aligned = super::read_aligned_exact_at(&disk.shared.file, 0, used).unwrap();
        let raw_disk = aligned.as_slice();
        for needle in needles {
            assert!(
                !raw_disk.windows(needle.len()).any(|w| w == *needle),
                "plaintext leaked on disk: {}",
                String::from_utf8_lossy(needle)
            );
        }
    }

    fn open_test_encrypted_disk(
        dir: &Path,
        clock: CacheClock,
        policy: TtlPolicy,
        obs: Arc<TestObserver>,
    ) -> DiskCache {
        DiskCache::open(
            &DiskCacheConfig {
                path: dir.to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                index_memory: None,
            },
            256 * 1024 * 1024,
            false,
            Some(Ttl::new(policy, clock)),
            obs,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn encrypted_disk_hides_plaintext_and_crypto_shreds_mixed_age_regions_within_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, now_ms) = CacheClock::manual(0);
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        let disk = open_test_encrypted_disk(dir.path(), clock, policy, obs.clone());

        let secret_payload = b"TOP-SECRET-ENCRYPTED-PAYLOAD-9876543210";
        let key_old = CacheKey {
            kind: ObjectKind::new("tenant-secret-kind").unwrap(),
            object: ObjectKey::new("customer/12345/sensitive-object-key").unwrap(),
            range: 0..secret_payload.len() as u64,
            checksum: None,
        };
        let val_old = CacheValue {
            replica: ReplicaName::new("private-replica-east").unwrap(),
            mtime: 1_700_000_000,
            data: Bytes::from_static(secret_payload),
            object_size: secret_payload.len() as u64,
            cached_at: 1_700_000_123,
        };

        // Two entries 12h apart in the same active region.
        let hash_old = hash_key_128(&key_old);
        disk.enqueue_evicted(key_old.clone(), hash_old, val_old.clone(), 0, false);
        disk.flush().await;

        let half_ttl_ms = policy.ttl_ms() / 2;
        let half_epoch = policy.epoch_for(half_ttl_ms);
        now_ms.store(half_ttl_ms, Ordering::Release);
        let (key_new, val_new) = make_entry(42, 8192);
        let hash_new = hash_key_128(&key_new);
        disk.enqueue_evicted(
            key_new.clone(),
            hash_new,
            val_new.clone(),
            half_epoch,
            false,
        );
        disk.flush().await;

        assert_eq!(disk.stats().entries, 2);
        assert_eq!(disk.active_keys(), 2);
        assert_raw_disk_hides_plaintext(
            &disk,
            &[
                b"tenant-secret-kind",
                b"customer/12345/sensitive-object-key",
                b"private-replica-east",
                secret_payload,
            ],
        );

        let hit_old = disk
            .read(Priority::Normal, key_old.clone(), hash_old)
            .await
            .expect("old entry live before 24h");
        assert_eq!((hit_old.value, hit_old.epoch), (val_old, 0));

        now_ms.store(policy.ttl_ms(), Ordering::Release);
        disk.purge_expired_keys();
        assert_eq!(disk.active_keys(), 1);
        assert!(
            disk.read(Priority::Normal, key_old, hash_old)
                .await
                .is_none()
        );
        assert_eq!(obs.read_expired.load(Ordering::Relaxed), 1);
        assert_eq!(obs.corrupt.load(Ordering::Relaxed), 0);
        assert_eq!(disk.stats().entries, 1);

        let hit_new = disk
            .read(Priority::Normal, key_new.clone(), hash_new)
            .await
            .expect("newer entry in mixed-age region survives epoch 0 crypto-shredding");
        assert_eq!((hit_new.value, hit_new.epoch), (val_new, half_epoch));

        now_ms.store(policy.ttl_ms() * 2, Ordering::Release);
        disk.purge_expired_keys();
        assert_eq!(disk.active_keys(), 0);
        assert!(
            disk.read(Priority::Normal, key_new, hash_new)
                .await
                .is_none()
        );
        assert_eq!(obs.read_expired.load(Ordering::Relaxed), 2);
        assert_eq!(obs.corrupt.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn disk_eviction_overwrites_older_or_expired_resident_entry() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, now_ms) = CacheClock::manual(0);
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        let disk = open_test_encrypted_disk(dir.path(), clock, policy, obs.clone());

        let (key, val0) = make_entry(77, 1024);
        let hash128 = hash_key_128(&key);
        disk.enqueue_evicted(key.clone(), hash128, val0, 0, false);
        disk.flush().await;

        // Fresher epoch overwrites a live older-epoch entry instead of skipping as resident.
        now_ms.store(policy.epoch_ms(), Ordering::Release);
        let val1 = CacheValue {
            data: Bytes::from(vec![0xEFu8; 1024]),
            mtime: 1_700_000_999,
            ..make_entry(77, 1024).1
        };
        disk.enqueue_evicted(key.clone(), hash128, val1.clone(), 1, false);
        disk.flush().await;
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 0);
        let hit = disk
            .read(Priority::Normal, key.clone(), hash128)
            .await
            .expect("fresher epoch readable");
        assert_eq!((hit.value, hit.epoch), (val1, 1));

        // Expire without purging so DiskIndex still holds the stale SlotLocation, then rewrite.
        now_ms.store(policy.epoch_expires_at(1), Ordering::Release);
        let fresh_epoch = policy.epoch_for(now_ms.load(Ordering::Acquire));
        let (_, mut val2) = make_entry(78, 1024);
        val2.cached_at = 1_700_086_400;
        disk.enqueue_evicted(key.clone(), hash128, val2.clone(), fresh_epoch, false);
        disk.flush().await;
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 0);
        let hit = disk
            .read(Priority::Normal, key.clone(), hash128)
            .await
            .expect("fresh entry must overwrite expired resident index entry");
        assert_eq!((&hit.value, hit.epoch), (&val2, fresh_epoch));

        disk.enqueue_evicted(key, hash128, val2, 1, false);
        assert_eq!(obs.write_expired.load(Ordering::Relaxed), 1);

        // Out-of-order queued evictions (newer then older before flush) must not let the older
        // epoch clobber the fresher entry at publish time.
        let (key_ooo, val_older) = make_entry(79, 1024);
        let hash_ooo = hash_key_128(&key_ooo);
        let val_newer = CacheValue {
            data: Bytes::from(vec![0xABu8; 1024]),
            ..val_older.clone()
        };
        disk.enqueue_evicted(
            key_ooo.clone(),
            hash_ooo,
            val_newer.clone(),
            fresh_epoch,
            false,
        );
        disk.enqueue_evicted(key_ooo.clone(), hash_ooo, val_older, fresh_epoch - 1, false);
        disk.flush().await;
        let hit = disk
            .read(Priority::Normal, key_ooo, hash_ooo)
            .await
            .expect("newer queued entry preserved");
        assert_eq!((hit.value, hit.epoch), (val_newer, fresh_epoch));
    }

    #[tokio::test]
    async fn encrypted_disk_second_chance_reinsertion_preserves_original_ttl_and_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, now_ms) = CacheClock::manual(0);
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        // max_entries = 40 -> max_entries_per_region = 20 across a 4-region ring.
        let disk = DiskCache::open(
            &DiskCacheConfig {
                path: dir.path().to_owned(),
                capacity: DiskCapacity::Bytes(ByteSize::b(4 * REGION_SIZE)),
                index_memory: Some(ByteSize::b(40 * ESTIMATED_INDEX_BYTES_PER_ENTRY)),
            },
            256 * 1024 * 1024,
            false,
            Some(Ttl::new(policy, clock)),
            obs.clone(),
        )
        .unwrap();

        let (hot_key, hot_val) = make_entry(0, 512);
        let hot_hash = hash_key_128(&hot_key);
        disk.enqueue_evicted(hot_key.clone(), hot_hash, hot_val.clone(), 0, false);

        let half_ttl = policy.ttl_ms() / 2;
        let half_epoch = policy.epoch_for(half_ttl);
        now_ms.store(half_ttl, Ordering::Release);
        for i in 1..30u64 {
            let (k, v) = make_entry(i, 512);
            disk.enqueue_evicted(k.clone(), hash_key_128(&k), v, half_epoch, false);
        }
        disk.flush().await;

        // Re-enqueue hot_key at t=12h with original epoch 0 under index pressure to trigger
        // second-chance reinsertion.
        disk.enqueue_evicted(hot_key.clone(), hot_hash, hot_val.clone(), 0, true);
        disk.flush().await;
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 1);

        let loc = disk
            .shared
            .index
            .get(hot_hash)
            .expect("reinserted entry indexed");
        assert_eq!(
            loc.ttl_epoch, 0,
            "second-chance reinsertion must preserve original fetch epoch"
        );

        // An older-epoch eviction must not replace or reinsert over a fresher resident entry.
        let (fresher_key, fresher_val) = make_entry(1, 512);
        let fresher_hash = hash_key_128(&fresher_key);
        disk.enqueue_evicted(fresher_key, fresher_hash, fresher_val, 0, true);
        disk.flush().await;
        assert_eq!(obs.reinserted.load(Ordering::Relaxed), 1);
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 1);
        assert_eq!(
            disk.shared.index.get(fresher_hash).unwrap().ttl_epoch,
            half_epoch
        );

        now_ms.store(20 * 3_600_000, Ordering::Release);
        let hit = disk
            .read(Priority::Normal, hot_key.clone(), hot_hash)
            .await
            .expect("reinserted entry readable before original 24h TTL");
        assert_eq!((hit.value, hit.epoch), (hot_val, 0));

        now_ms.store(policy.ttl_ms(), Ordering::Release);
        disk.purge_expired_keys();
        assert!(
            disk.read(Priority::Normal, hot_key, hot_hash)
                .await
                .is_none()
        );
        let (newer_key, newer_val) = make_entry(25, 512);
        let newer_hit = disk
            .read(
                Priority::Normal,
                newer_key.clone(),
                hash_key_128(&newer_key),
            )
            .await
            .expect("entry fetched at 12h survives 24h");
        assert_eq!((newer_hit.value, newer_hit.epoch), (newer_val, half_epoch));
    }

    #[test]
    fn writer_drops_expired_zeroizes_failed_seal_and_skips_stale_before_reclaim() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, now_ms) = CacheClock::manual(0);
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        let ttl = Ttl::new(policy, clock);

        // Failed seal (expired epoch) must zeroize plaintext written into the staging slice.
        let ring = EpochKeyRing::new(Some(ttl.clone())).unwrap();
        let (key_a, val_a) = make_entry(1, 512);
        let entry_len = entry_encoded_len(&key_a, &val_a);
        let mut buf = vec![0xAAu8; entry_len];
        let expired_loc = SlotLocation {
            region_id: 0,
            generation: 1,
            offset: 0,
            len: entry_len as u32,
            ttl_epoch: 0,
        };
        now_ms.store(policy.epoch_expires_at(0), Ordering::Release);
        assert_eq!(
            encode_entry(&mut buf, expired_loc, &key_a, &val_a, &ring),
            Err(SealError::Expired)
        );
        assert!(buf.iter().all(|&b| b == 0));

        // Reset clock to epoch 1 so epochs 0 and 1 are both live; configure max_entries = 2
        // (1 entry per region across 3 regions) to force rollover and index pressure.
        now_ms.store(policy.epoch_ms(), Ordering::Release);
        let file = tempfile::tempfile_in(dir.path()).unwrap();
        file.set_len(3 * REGION_SIZE).unwrap();
        let regions: Box<[Arc<RegionState>]> =
            (0..3).map(|_| Arc::new(RegionState::new())).collect();
        regions[0].write_epoch.store(1, Ordering::Release);
        let shared = DiskShared {
            file,
            index: DiskIndex::new(),
            regions,
            current_epoch: AtomicU64::new(1),
            oldest_live_epoch: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            max_entries: 2,
            crypto: EpochKeyRing::new(Some(ttl)).unwrap(),
            metrics: obs.clone(),
        };
        let mut writer = WriterState::new(&shared);
        let make_item = |key: &CacheKey, value: &CacheValue, ttl_epoch| WriteItem {
            encoded_len: entry_encoded_len(key, value),
            hash128: hash_key_128(key),
            key: key.clone(),
            value: value.clone(),
            ttl_epoch,
            reinserted: false,
        };

        // 1. A(epoch 1) staged, then A(epoch 0) triggers flush and is skipped post-flush.
        let (key_b, val_b) = make_entry(2, 512);
        writer.stage_item(&make_item(&key_a, &val_a, 1));
        writer.stage_item(&make_item(&key_a, &val_a, 0));
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 1);

        // 2. Fill index to 2/2 with B(epoch 1), then stage A(epoch 0): pre-reclaim freshness
        // check skips A(epoch 0) without reclaiming region 0 or replacing A(epoch 1).
        writer.stage_item(&make_item(&key_b, &val_b, 1));
        writer.flush_staging();
        writer.stage_item(&make_item(&key_a, &val_a, 0));
        writer.flush_staging();
        assert_eq!(obs.skipped_resident.load(Ordering::Relaxed), 2);
        assert_eq!(obs.reclaims_index.load(Ordering::Relaxed), 0);
        assert_eq!(shared.index.get(hash_key_128(&key_a)).unwrap().ttl_epoch, 1);

        // 3. Expired queued item is dropped in stage_item without writing.
        now_ms.store(policy.epoch_expires_at(0), Ordering::Release);
        let (key_exp, val_exp) = make_entry(3, 512);
        writer.stage_item(&make_item(&key_exp, &val_exp, 0));
        assert_eq!(obs.write_expired.load(Ordering::Relaxed), 1);
        assert!(shared.index.get(hash_key_128(&key_exp)).is_none());
    }

    #[tokio::test]
    async fn disk_cache_roundtrips_and_isolates_checksum_keys() {
        let dir = tempfile::tempdir().unwrap();
        let obs = Arc::new(TestObserver::default());
        let (clock, _) = CacheClock::manual(0);
        let disk = open_test_encrypted_disk(
            dir.path(),
            clock,
            TtlPolicy::new(Duration::from_hours(24)).unwrap(),
            obs.clone(),
        );
        let variants = [
            (None, b"unvalidated".as_slice()),
            (Some(Checksum::Crc64Nvme(0)), b"zero-crc".as_slice()),
            (Some(Checksum::Crc64Nvme(42)), b"verified".as_slice()),
        ];
        let entry = |checksum, payload: &[u8]| {
            let (mut key, mut value) = make_entry(1, payload.len());
            key.range = 0..PAGE_SIZE;
            key.checksum = checksum;
            value.data = Bytes::copy_from_slice(payload);
            (key, value)
        };
        for (checksum, payload) in variants {
            let (key, value) = entry(checksum, payload);
            disk.enqueue_evicted(key.clone(), hash_key_128(&key), value, 0, false);
        }
        disk.flush().await;
        assert_eq!(obs.written.load(Ordering::Relaxed), 3);

        for (checksum, payload) in variants {
            let (key, _) = entry(checksum, payload);
            let hit = disk
                .read(Priority::Normal, key.clone(), hash_key_128(&key))
                .await;
            assert_eq!(hit.unwrap().value.data.as_ref(), payload);
        }
        let (missing, _) = entry(Some(Checksum::Crc64Nvme(99)), b"verified");
        assert!(
            disk.read(Priority::Normal, missing.clone(), hash_key_128(&missing))
                .await
                .is_none()
        );
    }

    #[rstest]
    #[case::unknown_alg(2, 8)]
    #[case::none_with_len(CHECKSUM_ALG_NONE, 8)]
    #[case::crc64_short_len(CHECKSUM_ALG_CRC64NVME, 4)]
    fn disk_decode_rejects_invalid_checksum_header(#[case] alg: u8, #[case] len: u8) {
        let ring = EpochKeyRing::new(None).unwrap();
        let (mut key, value) = make_entry(1, 4);
        key.checksum = Some(Checksum::Crc64Nvme(0x0123_4567_89ab_cdef));
        let entry_len = entry_encoded_len(&key, &value);
        let loc = SlotLocation {
            region_id: 0,
            generation: 1,
            offset: 0,
            len: entry_len as u32,
            ttl_epoch: 0,
        };

        let mut buf = zeroed_aligned_buf(entry_len.next_multiple_of(IO_ALIGN));
        let raw = &mut buf.as_mut_slice()[..entry_len];
        super::write_inner_payload(&mut raw[super::OUTER_HEADER_LEN..], &key, &value);
        raw[super::OUTER_HEADER_LEN + 6] = alg;
        raw[super::OUTER_HEADER_LEN + 7] = len;
        let sealed = ring
            .seal_for_epoch(
                0,
                &super::entry_aad(loc),
                &mut raw[super::OUTER_HEADER_LEN..],
            )
            .unwrap();
        raw[0..4].copy_from_slice(&super::DISK_MAGIC);
        raw[4..8].copy_from_slice(&loc.generation.to_be_bytes());
        raw[8..16].copy_from_slice(&0u64.to_be_bytes());
        raw[super::NONCE_OFFSET..super::TAG_OFFSET].copy_from_slice(&sealed.nonce);
        raw[super::TAG_OFFSET..super::OUTER_HEADER_LEN].copy_from_slice(&sealed.tag);

        assert!(matches!(
            decode_entry(buf, 0, loc, &key, &ring),
            Err(DecodeError::Corrupt)
        ));
    }
}
