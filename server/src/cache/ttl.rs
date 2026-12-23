//! Coarse-epoch TTL policy and ephemeral AEGIS-128X2 key ring for disk encryption.
//!
//! See `docs/ttl-and-disk-encryption.md` for retention semantics, key lifecycle, and deliberate
//! design tradeoffs.

#[cfg(test)]
use std::sync::Arc;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

use aegis::aegis128x2::Aegis128X2;
use parking_lot::{RwLock, RwLockWriteGuard};
use zeroize::{Zeroize, Zeroizing};

const DISK_AEAD_KEY_LEN: usize = 16;
pub(crate) const DISK_AEAD_NONCE_LEN: usize = 16;
pub(crate) const DISK_AEAD_TAG_LEN: usize = 16;

const MIN_TTL_MS: u64 = 1_000;
const MIN_SWEEP_INTERVAL_MS: u64 = 50;
const MAX_SWEEP_INTERVAL_MS: u64 = 1_000;
const MAX_RETIREMENT_MARGIN_MS: u64 = 5 * 60 * 1_000;
const TARGET_EPOCHS_PER_TTL: u64 = 64;

#[derive(Clone, Debug)]
pub(crate) struct CacheClock {
    inner: ClockInner,
}

#[derive(Clone, Debug)]
enum ClockInner {
    System(Instant),
    #[cfg(test)]
    Manual(Arc<AtomicU64>),
}

impl CacheClock {
    pub(crate) fn new() -> Self {
        Self {
            inner: ClockInner::System(Instant::now()),
        }
    }

    #[cfg(test)]
    pub(crate) fn manual(initial_ms: u64) -> (Self, Arc<AtomicU64>) {
        let now = Arc::new(AtomicU64::new(initial_ms));
        (
            Self {
                inner: ClockInner::Manual(Arc::clone(&now)),
            },
            now,
        )
    }

    pub(crate) fn now_ms(&self) -> u64 {
        match &self.inner {
            ClockInner::System(origin) => {
                u64::try_from(origin.elapsed().as_millis()).unwrap_or(u64::MAX)
            }
            #[cfg(test)]
            ClockInner::Manual(ms) => ms.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TtlPolicy {
    ttl_ms: u64,
    effective_ttl_ms: u64,
    epoch_ms: u64,
    sweep_interval: Duration,
}

impl TtlPolicy {
    pub(crate) fn new(ttl: Duration) -> eyre::Result<Self> {
        let millis = ttl.as_millis();
        eyre::ensure!(
            millis >= u128::from(MIN_TTL_MS),
            "cache TTL must be at least 1s"
        );
        let ttl_ms = u64::try_from(millis)
            .ok()
            .filter(|&ms| ms <= u64::MAX / 2)
            .ok_or_else(|| eyre::eyre!("cache TTL is too large"))?;
        let sweep_interval_ms = (ttl_ms / 20).clamp(MIN_SWEEP_INTERVAL_MS, MAX_SWEEP_INTERVAL_MS);
        // Retire epochs ahead of the hard TTL so in-flight disk operations and periodic sweeps
        // finish before the deadline.
        let margin_ms = (ttl_ms / 16).clamp(sweep_interval_ms * 2, MAX_RETIREMENT_MARGIN_MS);
        let effective_ttl_ms = ttl_ms - margin_ms;
        let epoch_ms = (effective_ttl_ms / TARGET_EPOCHS_PER_TTL).max(1);
        Ok(Self {
            ttl_ms,
            effective_ttl_ms,
            epoch_ms,
            sweep_interval: Duration::from_millis(sweep_interval_ms),
        })
    }

    pub(crate) const fn ttl_ms(self) -> u64 {
        self.ttl_ms
    }

    pub(crate) const fn effective_ttl_ms(self) -> u64 {
        self.effective_ttl_ms
    }

    pub(crate) const fn epoch_ms(self) -> u64 {
        self.epoch_ms
    }

    pub(crate) const fn sweep_interval(self) -> Duration {
        self.sweep_interval
    }

    pub(crate) const fn min_usable_ttl(self) -> Duration {
        Duration::from_millis(self.effective_ttl_ms.saturating_sub(self.epoch_ms))
    }

    pub(crate) const fn epoch_for(self, now_ms: u64) -> u64 {
        now_ms / self.epoch_ms
    }

    pub(crate) const fn epoch_expires_at(self, epoch: u64) -> u64 {
        epoch
            .saturating_mul(self.epoch_ms)
            .saturating_add(self.effective_ttl_ms)
    }

    pub(crate) const fn is_epoch_live(self, epoch: u64, now_ms: u64) -> bool {
        now_ms < self.epoch_expires_at(epoch)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Ttl {
    policy: TtlPolicy,
    clock: CacheClock,
}

impl Ttl {
    pub(crate) fn new(policy: TtlPolicy, clock: CacheClock) -> Self {
        Self { policy, clock }
    }

    pub(crate) const fn policy(&self) -> TtlPolicy {
        self.policy
    }

    pub(crate) fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    pub(crate) fn current_epoch(&self) -> u64 {
        self.policy.epoch_for(self.clock.now_ms())
    }

    pub(crate) fn is_live(&self, epoch: u64) -> bool {
        self.policy.is_epoch_live(epoch, self.clock.now_ms())
    }
}

/// Aborts the process if dropped while unwinding so TTL-enforcing background threads fail closed.
pub(crate) struct AbortOnPanic;

impl Drop for AbortOnPanic {
    fn drop(&mut self) {
        if thread::panicking() {
            std::process::abort();
        }
    }
}

struct EpochKey {
    /// Heap-boxed and filled in place so container moves (`VecDeque` shifts, growth, or
    /// `pop_front`) copy only a pointer and never leave unwiped key bytes in ring storage.
    key: Box<Zeroizing<[u8; DISK_AEAD_KEY_LEN]>>,
    nonce_prefix: [u8; 8],
    next_counter: AtomicU64,
}

impl EpochKey {
    fn generate() -> Result<Self, getrandom::Error> {
        let mut key = Box::new(Zeroizing::new([0u8; DISK_AEAD_KEY_LEN]));
        let mut nonce_prefix = [0u8; 8];
        getrandom::fill(&mut **key)?;
        getrandom::fill(&mut nonce_prefix)?;
        Ok(Self {
            key,
            nonce_prefix,
            next_counter: AtomicU64::new(0),
        })
    }

    fn seal(&self, aad: &[u8], plaintext_in_out: &mut [u8]) -> Result<SealedHeader, SealError> {
        let counter = self
            .next_counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                cur.checked_add(1)
            })
            .map_err(|_| SealError::Failed)?;
        let mut nonce = [0u8; DISK_AEAD_NONCE_LEN];
        nonce[0..8].copy_from_slice(&self.nonce_prefix);
        nonce[8..16].copy_from_slice(&counter.to_be_bytes());
        let tag = Aegis128X2::<DISK_AEAD_TAG_LEN>::new(&self.key, &nonce)
            .encrypt_in_place(plaintext_in_out, aad);
        Ok(SealedHeader { nonce, tag })
    }

    fn open_in_place(
        &self,
        nonce: [u8; DISK_AEAD_NONCE_LEN],
        aad: &[u8],
        tag: &[u8; DISK_AEAD_TAG_LEN],
        ciphertext_in_out: &mut [u8],
    ) -> bool {
        Aegis128X2::<DISK_AEAD_TAG_LEN>::new(&self.key, &nonce)
            .decrypt_in_place(ciphertext_in_out, tag, aad)
            .is_ok()
    }
}

pub(crate) struct SealedHeader {
    pub(crate) nonce: [u8; DISK_AEAD_NONCE_LEN],
    pub(crate) tag: [u8; DISK_AEAD_TAG_LEN],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SealError {
    Expired,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenError {
    Expired,
    Corrupt,
}

fn find_key(keys: &VecDeque<(u64, EpochKey)>, epoch: u64) -> Option<&EpochKey> {
    keys.binary_search_by_key(&epoch, |(ep, _)| *ep)
        .ok()
        .map(|idx| &keys[idx].1)
}

enum KeyRingInner {
    Static(EpochKey),
    Rotating {
        ttl: Ttl,
        /// Ordered by ascending epoch.
        keys: RwLock<VecDeque<(u64, EpochKey)>>,
    },
}

pub(crate) struct EpochKeyRing {
    inner: KeyRingInner,
}

impl EpochKeyRing {
    pub(crate) fn new(ttl: Option<Ttl>) -> eyre::Result<Self> {
        let inner = match ttl {
            Some(ttl) => KeyRingInner::Rotating {
                ttl,
                keys: RwLock::new(VecDeque::new()),
            },
            None => KeyRingInner::Static(EpochKey::generate().map_err(|err| {
                eyre::eyre!("failed to generate disk cache encryption key: {err}")
            })?),
        };
        Ok(Self { inner })
    }

    pub(crate) const fn ttl(&self) -> Option<&Ttl> {
        match &self.inner {
            KeyRingInner::Static(_) => None,
            KeyRingInner::Rotating { ttl, .. } => Some(ttl),
        }
    }

    pub(crate) fn is_epoch_live(&self, epoch: u64) -> bool {
        match &self.inner {
            KeyRingInner::Static(_) => true,
            KeyRingInner::Rotating { ttl, .. } => ttl.is_live(epoch),
        }
    }

    #[cfg(test)]
    pub(crate) fn active_keys(&self) -> u64 {
        match &self.inner {
            KeyRingInner::Static(_) => 1,
            KeyRingInner::Rotating { keys, .. } => keys.read().len() as u64,
        }
    }

    pub(crate) fn seal_for_epoch(
        &self,
        epoch: u64,
        aad: &[u8],
        plaintext_in_out: &mut [u8],
    ) -> Result<SealedHeader, SealError> {
        match &self.inner {
            KeyRingInner::Static(key) => {
                debug_assert_eq!(epoch, 0);
                key.seal(aad, plaintext_in_out)
            }
            KeyRingInner::Rotating { ttl, keys } => {
                {
                    let guard = keys.read();
                    if !ttl.is_live(epoch) {
                        return Err(SealError::Expired);
                    }
                    if let Some(key) = find_key(&guard, epoch) {
                        return key.seal(aad, plaintext_in_out);
                    }
                }

                let mut guard = keys.write();
                if !ttl.is_live(epoch) {
                    return Err(SealError::Expired);
                }
                let idx = match guard.binary_search_by_key(&epoch, |(ep, _)| *ep) {
                    Ok(idx) => idx,
                    Err(idx) => {
                        let key = EpochKey::generate().map_err(|_| SealError::Failed)?;
                        guard.insert(idx, (epoch, key));
                        idx
                    }
                };
                // Downgrade before running AEAD so concurrent readers are not blocked during
                // sealing.
                let guard = RwLockWriteGuard::downgrade(guard);
                guard[idx].1.seal(aad, plaintext_in_out)
            }
        }
    }

    pub(crate) fn open_in_place(
        &self,
        epoch: u64,
        nonce: [u8; DISK_AEAD_NONCE_LEN],
        aad: &[u8],
        tag: &[u8; DISK_AEAD_TAG_LEN],
        ciphertext_in_out: &mut [u8],
    ) -> Result<(), OpenError> {
        match &self.inner {
            KeyRingInner::Static(key) => {
                if epoch != 0 || !key.open_in_place(nonce, aad, tag, ciphertext_in_out) {
                    return Err(OpenError::Corrupt);
                }
                Ok(())
            }
            KeyRingInner::Rotating { ttl, keys } => {
                let guard = keys.read();
                if !ttl.is_live(epoch) {
                    return Err(OpenError::Expired);
                }
                let Some(key) = find_key(&guard, epoch) else {
                    return Err(OpenError::Expired);
                };
                if !key.open_in_place(nonce, aad, tag, ciphertext_in_out) {
                    return Err(OpenError::Corrupt);
                }
                if !ttl.is_live(epoch) {
                    ciphertext_in_out.zeroize();
                    return Err(OpenError::Expired);
                }
                Ok(())
            }
        }
    }

    pub(crate) fn purge_expired(&self) {
        let KeyRingInner::Rotating { ttl, keys } = &self.inner else {
            return;
        };
        {
            let guard = keys.read();
            if guard.front().is_none_or(|(epoch, _)| ttl.is_live(*epoch)) {
                return;
            }
        }
        let mut dropped = Vec::new();
        {
            let mut guard = keys.write();
            let now_ms = ttl.now_ms();
            while guard
                .front()
                .is_some_and(|(epoch, _)| !ttl.policy().is_epoch_live(*epoch, now_ms))
            {
                dropped.extend(guard.pop_front());
            }
        }
        drop(dropped);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Barrier,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use proptest::{prop_assert, prop_assert_eq, proptest};

    use super::{
        CacheClock, EpochKeyRing, KeyRingInner, OpenError, SealError, SealedHeader, Ttl, TtlPolicy,
    };

    #[test]
    fn ttl_policy_validation() {
        assert!(TtlPolicy::new(Duration::ZERO).is_err());
        assert!(TtlPolicy::new(Duration::from_millis(999)).is_err());
        assert!(TtlPolicy::new(Duration::MAX).is_err());

        let one_sec = TtlPolicy::new(Duration::from_secs(1)).unwrap();
        assert_eq!(one_sec.ttl_ms(), 1_000);
        assert_eq!(one_sec.sweep_interval(), Duration::from_millis(50));
        assert_eq!(one_sec.effective_ttl_ms(), 900);
        assert_eq!(one_sec.min_usable_ttl(), Duration::from_millis(900 - 14));

        let one_hour = TtlPolicy::new(Duration::from_hours(1)).unwrap();
        assert_eq!(one_hour.sweep_interval(), Duration::from_secs(1));
        assert_eq!(one_hour.effective_ttl_ms(), 3_600_000 - 225_000);

        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        assert_eq!(policy.ttl_ms(), 86_400_000);
        assert_eq!(policy.sweep_interval(), Duration::from_secs(1));
        assert_eq!(policy.effective_ttl_ms(), 86_400_000 - 300_000);
        assert_eq!(policy.epoch_ms(), (86_400_000 - 300_000) / 64);
        assert!(!policy.is_epoch_live(policy.epoch_for(u64::MAX), u64::MAX));
    }

    proptest! {
        #[test]
        fn prop_epoch_never_outlives_ttl(
            ttl_ms in 1_000u64..=31_536_000_000u64,
            fetched_at_ms in 0u64..=100_000_000_000u64,
            delta_ms in 0u64..=100_000_000_000u64,
        ) {
            let policy = TtlPolicy::new(Duration::from_millis(ttl_ms)).unwrap();
            let epoch = policy.epoch_for(fetched_at_ms);
            let exp = policy.epoch_expires_at(epoch);
            let hard_deadline = fetched_at_ms.saturating_add(policy.ttl_ms());

            prop_assert!(
                exp.saturating_add(policy.sweep_interval().as_millis() as u64 * 2)
                    <= hard_deadline
            );
            prop_assert!(
                exp >= fetched_at_ms
                    .saturating_add(policy.effective_ttl_ms())
                    .saturating_sub(policy.epoch_ms())
            );

            let now_ms = fetched_at_ms.saturating_add(delta_ms);
            prop_assert_eq!(policy.is_epoch_live(epoch, now_ms), now_ms < exp);
        }
    }

    #[test]
    fn keyring_aead_and_ttl_purge() {
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let ring = EpochKeyRing::new(Some(Ttl::new(policy, clock))).unwrap();
        let aad = b"slot-aad";

        let mut ct0 = b"epoch0 payload".to_vec();
        let SealedHeader { nonce: n0, tag: t0 } = ring.seal_for_epoch(0, aad, &mut ct0).unwrap();
        assert_ne!(ct0, b"epoch0 payload");

        let mut bad_aad = ct0.clone();
        assert_eq!(
            ring.open_in_place(0, n0, b"wrong-aa", &t0, &mut bad_aad),
            Err(OpenError::Corrupt)
        );
        let mut bad_tag = t0;
        bad_tag[0] ^= 1;
        let mut bad_tag_ct = ct0.clone();
        assert_eq!(
            ring.open_in_place(0, n0, aad, &bad_tag, &mut bad_tag_ct),
            Err(OpenError::Corrupt)
        );
        assert!(bad_tag_ct.iter().all(|&b| b == 0));

        now_ms.store(policy.epoch_ms(), Ordering::Release);
        let mut ct1 = b"epoch1 payload".to_vec();
        let SealedHeader { nonce: n1, tag: t1 } = ring.seal_for_epoch(1, aad, &mut ct1).unwrap();
        assert_ne!(n0, n1);
        assert_eq!(ring.active_keys(), 2);

        let exp0 = policy.epoch_expires_at(0);
        now_ms.store(exp0, Ordering::Release);
        assert_eq!(
            ring.open_in_place(0, n0, aad, &t0, &mut ct0),
            Err(OpenError::Expired)
        );
        assert_eq!(
            ring.seal_for_epoch(0, aad, &mut [0u8; 8]).err(),
            Some(SealError::Expired)
        );
        ring.purge_expired();
        assert_eq!(ring.active_keys(), 1);
        ring.open_in_place(1, n1, aad, &t1, &mut ct1).unwrap();
        assert_eq!(ct1, b"epoch1 payload");

        let exp1 = policy.epoch_expires_at(1);
        now_ms.store(exp1, Ordering::Release);
        ring.purge_expired();
        assert_eq!(ring.active_keys(), 0);

        let static_ring = EpochKeyRing::new(None).unwrap();
        assert_eq!(static_ring.active_keys(), 1);
        let mut ct = b"ephemeral payload".to_vec();
        let hdr = static_ring.seal_for_epoch(0, aad, &mut ct).unwrap();
        static_ring.purge_expired();
        assert_eq!(static_ring.active_keys(), 1);
        assert_eq!(
            static_ring.open_in_place(99, hdr.nonce, aad, &hdr.tag, &mut ct.clone()),
            Err(OpenError::Corrupt)
        );
        static_ring
            .open_in_place(0, hdr.nonce, aad, &hdr.tag, &mut ct)
            .unwrap();
        assert_eq!(ct, b"ephemeral payload");

        let KeyRingInner::Static(ref key) = static_ring.inner else {
            unreachable!();
        };
        key.next_counter.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(
            static_ring.seal_for_epoch(0, aad, &mut [0u8; 8]).err(),
            Some(SealError::Failed)
        );
    }

    #[test]
    fn epoch_key_material_is_heap_pinned_across_deque_shifts_growth_and_purge() {
        let policy = TtlPolicy::new(Duration::from_hours(24)).unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let ring = EpochKeyRing::new(Some(Ttl::new(policy, clock))).unwrap();
        let aad = b"slot-aad";

        let mut buf = [0u8; 8];
        ring.seal_for_epoch(20, aad, &mut buf).unwrap();
        let KeyRingInner::Rotating { keys, .. } = &ring.inner else {
            unreachable!();
        };
        let (entry_addr_before, key_addr_before) = {
            let guard = keys.read();
            let entry = &guard[0];
            let entry_addr = std::ptr::from_ref(entry).addr();
            let key_addr = entry.1.key.as_ptr().addr();
            assert!(!(entry_addr..entry_addr + size_of_val(entry)).contains(&key_addr));
            (entry_addr, key_addr)
        };

        // Insert earlier epochs (shifting epoch 20) and enough later epochs to force reallocation.
        for epoch in (0..20).chain(21..64) {
            ring.seal_for_epoch(epoch, aad, &mut buf).unwrap();
        }
        {
            let guard = keys.read();
            let idx = guard.binary_search_by_key(&20, |(ep, _)| *ep).unwrap();
            let entry = &guard[idx];
            assert_ne!(std::ptr::from_ref(entry).addr(), entry_addr_before);
            assert_eq!(entry.1.key.as_ptr().addr(), key_addr_before);
        }

        now_ms.store(policy.epoch_expires_at(0), Ordering::Release);
        ring.purge_expired();
        {
            let guard = keys.read();
            assert!(guard.binary_search_by_key(&0, |(ep, _)| *ep).is_err());
            let idx = guard.binary_search_by_key(&20, |(ep, _)| *ep).unwrap();
            assert_eq!(guard[idx].1.key.as_ptr().addr(), key_addr_before);
        }
    }

    #[test]
    fn concurrent_seal_open_and_purge_maintain_epoch_invariants() {
        let policy = TtlPolicy::new(Duration::from_secs(10)).unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let ttl = Ttl::new(policy, clock);
        let ring = EpochKeyRing::new(Some(ttl.clone())).unwrap();
        let barrier = Barrier::new(5);
        let done = AtomicBool::new(false);
        let opened = AtomicUsize::new(0);
        let expired = AtomicUsize::new(0);

        let verify_open = |epoch: u64, hdr: &SealedHeader, aad: &[u8], ct: &[u8], plain: &[u8]| {
            let mut buf = ct.to_vec();
            match ring.open_in_place(epoch, hdr.nonce, aad, &hdr.tag, &mut buf) {
                Ok(()) => {
                    assert_eq!(buf, plain);
                    opened.fetch_add(1, Ordering::Relaxed);
                    true
                }
                Err(OpenError::Expired) => {
                    assert!(!ttl.is_live(epoch));
                    expired.fetch_add(1, Ordering::Relaxed);
                    false
                }
                Err(OpenError::Corrupt) => panic!("valid ciphertext must never fail as corrupt"),
            }
        };

        thread::scope(|s| {
            let (ring, ttl, barrier, done, opened, expired, verify) = (
                &ring,
                &ttl,
                &barrier,
                &done,
                &opened,
                &expired,
                &verify_open,
            );
            for worker in 0..4u64 {
                s.spawn(move || {
                    barrier.wait();
                    let aad = worker.to_be_bytes();
                    let mut step = 0u64;
                    let mut saved: Option<(u64, SealedHeader, Vec<u8>, Vec<u8>)> = None;
                    while !done.load(Ordering::Acquire) {
                        step += 1;
                        let epoch = ttl.current_epoch();
                        let plain = format!("w{worker}-s{step}").into_bytes();
                        let mut ct = plain.clone();
                        match ring.seal_for_epoch(epoch, &aad, &mut ct) {
                            Ok(hdr) => {
                                if verify(epoch, &hdr, &aad, &ct, &plain) && saved.is_none() {
                                    saved = Some((epoch, hdr, ct, plain));
                                }
                            }
                            Err(SealError::Expired) => {
                                assert!(!ttl.is_live(epoch));
                                expired.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(SealError::Failed) => panic!("unexpected seal failure"),
                        }
                        if let Some((e, ref hdr, ref ct, ref plain)) = saved
                            && !verify(e, hdr, &aad, ct, plain)
                        {
                            saved = None;
                        }
                    }
                });
            }

            let now_ms = &now_ms;
            s.spawn(move || {
                barrier.wait();
                let deadline = Instant::now() + Duration::from_secs(5);
                while opened.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
                    thread::yield_now();
                }
                let steps = (policy.ttl_ms() * 2) / policy.epoch_ms() + 2;
                for step in 1..=steps {
                    let t = step * policy.epoch_ms();
                    now_ms.store(t, Ordering::Release);
                    ring.purge_expired();
                    thread::yield_now();
                }
                while expired.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
                    thread::yield_now();
                }
                done.store(true, Ordering::Release);
            });
        });

        assert!(opened.load(Ordering::Relaxed) > 0);
        assert!(expired.load(Ordering::Relaxed) > 0);

        let final_t = now_ms
            .load(Ordering::Acquire)
            .saturating_add(policy.ttl_ms());
        now_ms.store(final_t, Ordering::Release);
        ring.purge_expired();
        assert_eq!(ring.active_keys(), 0);
    }
}
