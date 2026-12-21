//! Coarse-epoch TTL policy and ephemeral AES-256-GCM key ring for disk encryption.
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

use aws_lc_rs::aead::{self, Aad, Nonce};
use parking_lot::{RwLock, RwLockWriteGuard};
use zeroize::{Zeroize, Zeroizing};

pub(crate) const DISK_AEAD_KEY_LEN: usize = 32;
pub(crate) const DISK_AEAD_NONCE_LEN: usize = 12;
pub(crate) const DISK_AEAD_TAG_LEN: usize = 16;

const MIN_TTL_MS: u64 = 1_000;
const MIN_SWEEP_INTERVAL_MS: u64 = 50;
const MAX_SWEEP_INTERVAL_MS: u64 = 1_000;
const MAX_RETIREMENT_MARGIN_MS: u64 = 5 * 60 * 1_000;
const TARGET_EPOCHS_PER_TTL: u64 = 64;
const MAX_ENCRYPTIONS_PER_KEY: u64 = 1u64 << 32;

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
    id: u64,
    aead: aead::LessSafeKey,
    nonce_prefix: [u8; 4],
    next_counter: AtomicU64,
}

impl EpochKey {
    fn generate(id: u64) -> Result<Self, SealError> {
        let mut raw_key = Zeroizing::new([0u8; DISK_AEAD_KEY_LEN]);
        let mut nonce_prefix = [0u8; 4];
        aws_lc_rs::rand::fill(&mut *raw_key).map_err(|_| SealError::Failed)?;
        aws_lc_rs::rand::fill(&mut nonce_prefix).map_err(|_| SealError::Failed)?;
        let unbound =
            aead::UnboundKey::new(&aead::AES_256_GCM, &*raw_key).map_err(|_| SealError::Failed)?;
        Ok(Self {
            id,
            aead: aead::LessSafeKey::new(unbound),
            nonce_prefix,
            next_counter: AtomicU64::new(0),
        })
    }

    fn reserve_counter(&self) -> Option<u64> {
        self.next_counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                (cur < MAX_ENCRYPTIONS_PER_KEY).then_some(cur + 1)
            })
            .ok()
    }

    fn seal_with_counter(
        &self,
        counter: u64,
        aad: &[u8],
        plaintext_in_out: &mut [u8],
    ) -> Result<SealedHeader, SealError> {
        let mut nonce = [0u8; DISK_AEAD_NONCE_LEN];
        nonce[0..4].copy_from_slice(&self.nonce_prefix);
        nonce[4..12].copy_from_slice(&counter.to_be_bytes());
        let tag = self
            .aead
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                plaintext_in_out,
            )
            .map_err(|_| SealError::Failed)?;
        let tag: [u8; DISK_AEAD_TAG_LEN] =
            tag.as_ref().try_into().map_err(|_| SealError::Failed)?;
        Ok(SealedHeader {
            key_id: self.id,
            nonce,
            tag,
        })
    }

    fn open_in_place(
        &self,
        nonce: [u8; DISK_AEAD_NONCE_LEN],
        aad: &[u8],
        tag: &[u8; DISK_AEAD_TAG_LEN],
        ciphertext_in_out: &mut [u8],
    ) -> bool {
        self.aead
            .open_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                tag,
                ciphertext_in_out,
            )
            .is_ok()
    }
}

pub(crate) struct SealedHeader {
    pub(crate) key_id: u64,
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

fn find_key(keys: &VecDeque<EpochKey>, key_id: u64) -> Option<&EpochKey> {
    keys.binary_search_by_key(&key_id, |k| k.id)
        .ok()
        .map(|idx| &keys[idx])
}

pub(crate) struct EpochKeyRing {
    ttl: Option<Ttl>,
    /// Ordered by ascending `id`: a 2-slot rotating ring (`[previous, current]`) when TTL is
    /// disabled, or rotating epoch keys (`id == epoch`) when TTL is enabled.
    keys: RwLock<VecDeque<EpochKey>>,
}

impl EpochKeyRing {
    pub(crate) fn new(ttl: Option<Ttl>) -> Self {
        Self {
            ttl,
            keys: RwLock::new(VecDeque::new()),
        }
    }

    pub(crate) const fn ttl(&self) -> Option<&Ttl> {
        self.ttl.as_ref()
    }

    pub(crate) fn is_epoch_live(&self, epoch: u64) -> bool {
        self.ttl.as_ref().is_none_or(|ttl| ttl.is_live(epoch))
    }

    pub(crate) const fn epoch_for_key(&self, key_id: u64) -> u64 {
        match self.ttl {
            Some(_) => key_id,
            None => 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn active_keys(&self) -> u64 {
        self.keys.read().len() as u64
    }

    pub(crate) fn seal_for_epoch(
        &self,
        epoch: u64,
        aad: &[u8],
        plaintext_in_out: &mut [u8],
    ) -> Result<SealedHeader, SealError> {
        let Some(ttl) = &self.ttl else {
            return self.seal_ephemeral(aad, plaintext_in_out);
        };
        {
            let keys = self.keys.read();
            if !ttl.is_live(epoch) {
                return Err(SealError::Expired);
            }
            if let Some(key) = find_key(&keys, epoch) {
                let counter = key.reserve_counter().ok_or(SealError::Failed)?;
                return key.seal_with_counter(counter, aad, plaintext_in_out);
            }
        }

        let mut keys = self.keys.write();
        if !ttl.is_live(epoch) {
            return Err(SealError::Expired);
        }
        let idx = match keys.binary_search_by_key(&epoch, |k| k.id) {
            Ok(idx) => idx,
            Err(idx) => {
                let key = EpochKey::generate(epoch)?;
                keys.insert(idx, key);
                idx
            }
        };
        // Downgrade before running AEAD so concurrent readers are not blocked during sealing.
        let keys = RwLockWriteGuard::downgrade(keys);
        let key = &keys[idx];
        let counter = key.reserve_counter().ok_or(SealError::Failed)?;
        key.seal_with_counter(counter, aad, plaintext_in_out)
    }

    fn seal_ephemeral(
        &self,
        aad: &[u8],
        plaintext_in_out: &mut [u8],
    ) -> Result<SealedHeader, SealError> {
        {
            let keys = self.keys.read();
            if let Some(key) = keys.back()
                && let Some(counter) = key.reserve_counter()
            {
                return key.seal_with_counter(counter, aad, plaintext_in_out);
            }
        }

        let mut retired = None;
        let result = {
            let mut keys = self.keys.write();
            let counter = if let Some(counter) = keys.back().and_then(EpochKey::reserve_counter) {
                counter
            } else {
                let next_id = keys
                    .back()
                    .map_or(Ok(0), |k| k.id.checked_add(1).ok_or(SealError::Failed))?;
                let key = EpochKey::generate(next_id)?;
                let counter = key.reserve_counter().ok_or(SealError::Failed)?;
                keys.push_back(key);
                if keys.len() > 2 {
                    retired = keys.pop_front();
                }
                counter
            };
            let keys = RwLockWriteGuard::downgrade(keys);
            keys.back()
                .ok_or(SealError::Failed)?
                .seal_with_counter(counter, aad, plaintext_in_out)
        };
        drop(retired);
        result
    }

    pub(crate) fn open_in_place(
        &self,
        key_id: u64,
        nonce: [u8; DISK_AEAD_NONCE_LEN],
        aad: &[u8],
        tag: &[u8; DISK_AEAD_TAG_LEN],
        ciphertext_in_out: &mut [u8],
    ) -> Result<(), OpenError> {
        let keys = self.keys.read();
        let epoch = self.epoch_for_key(key_id);
        if !self.is_epoch_live(epoch) {
            return Err(OpenError::Expired);
        }
        let Some(key) = find_key(&keys, key_id) else {
            return Err(
                if self.ttl.is_some() || keys.front().is_some_and(|front| key_id < front.id) {
                    OpenError::Expired
                } else {
                    OpenError::Corrupt
                },
            );
        };
        if !key.open_in_place(nonce, aad, tag, ciphertext_in_out) {
            return Err(OpenError::Corrupt);
        }
        if !self.is_epoch_live(epoch) {
            ciphertext_in_out.zeroize();
            return Err(OpenError::Expired);
        }
        Ok(())
    }

    /// Drops expired keys after in-flight crypto finishes.
    pub(crate) fn purge_expired(&self) {
        let Some(ttl) = &self.ttl else {
            return;
        };
        {
            let keys = self.keys.read();
            if keys.front().is_none_or(|front| ttl.is_live(front.id)) {
                return;
            }
        }
        let mut dropped = Vec::new();
        {
            let mut keys = self.keys.write();
            let now_ms = ttl.now_ms();
            while keys
                .front()
                .is_some_and(|front| !ttl.policy().is_epoch_live(front.id, now_ms))
            {
                dropped.extend(keys.pop_front());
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
        CacheClock, EpochKeyRing, MAX_ENCRYPTIONS_PER_KEY, OpenError, SealError, SealedHeader, Ttl,
        TtlPolicy,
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
        let ring = EpochKeyRing::new(Some(Ttl::new(policy, clock)));
        let aad = b"slot-aad";

        let mut ct0 = b"epoch0 payload".to_vec();
        let SealedHeader {
            key_id: k0,
            nonce: n0,
            tag: t0,
        } = ring.seal_for_epoch(0, aad, &mut ct0).unwrap();
        assert_eq!(k0, 0);
        assert_ne!(ct0, b"epoch0 payload");

        let mut bad_aad = ct0.clone();
        assert_eq!(
            ring.open_in_place(k0, n0, b"wrong-aa", &t0, &mut bad_aad),
            Err(OpenError::Corrupt)
        );
        let mut bad_tag = t0;
        bad_tag[0] ^= 1;
        let mut bad_tag_ct = ct0.clone();
        assert_eq!(
            ring.open_in_place(k0, n0, aad, &bad_tag, &mut bad_tag_ct),
            Err(OpenError::Corrupt)
        );

        now_ms.store(policy.epoch_ms(), Ordering::Release);
        let mut ct1 = b"epoch1 payload".to_vec();
        let SealedHeader {
            key_id: k1,
            nonce: n1,
            tag: t1,
        } = ring.seal_for_epoch(1, aad, &mut ct1).unwrap();
        assert_eq!(k1, 1);
        assert_ne!(n0, n1);
        assert_eq!(ring.active_keys(), 2);

        let exp0 = policy.epoch_expires_at(0);
        now_ms.store(exp0, Ordering::Release);
        assert_eq!(
            ring.open_in_place(k0, n0, aad, &t0, &mut ct0),
            Err(OpenError::Expired)
        );
        assert_eq!(
            ring.seal_for_epoch(0, aad, &mut [0u8; 8]).err(),
            Some(SealError::Expired)
        );
        ring.purge_expired();
        assert_eq!(ring.active_keys(), 1);
        ring.open_in_place(k1, n1, aad, &t1, &mut ct1).unwrap();
        assert_eq!(ct1, b"epoch1 payload");

        let exp1 = policy.epoch_expires_at(1);
        now_ms.store(exp1, Ordering::Release);
        ring.purge_expired();
        assert_eq!(ring.active_keys(), 0);
    }

    #[test]
    fn ephemeral_keyring_rotates_two_slots_at_seal_cap() {
        let aad = b"region=0;gen=1;off=0";
        let ephemeral = EpochKeyRing::new(None);

        let mut ct0 = b"ephemeral-0".to_vec();
        let h0 = ephemeral.seal_for_epoch(0, aad, &mut ct0).unwrap();
        assert_eq!(h0.key_id, 0);
        assert_eq!(ephemeral.active_keys(), 1);
        ephemeral.purge_expired();
        assert_eq!(ephemeral.active_keys(), 1);

        // Last allowed counter still uses key 0; next seal rotates to key 1 while retaining key 0.
        ephemeral
            .keys
            .read()
            .back()
            .unwrap()
            .next_counter
            .store(MAX_ENCRYPTIONS_PER_KEY - 1, Ordering::Relaxed);
        let mut ct0_last = b"ephemeral-0-last".to_vec();
        let h0_last = ephemeral.seal_for_epoch(0, aad, &mut ct0_last).unwrap();
        assert_eq!(h0_last.key_id, 0);
        assert_eq!(ephemeral.active_keys(), 1);

        let mut ct1 = b"ephemeral-1".to_vec();
        let h1 = ephemeral.seal_for_epoch(0, aad, &mut ct1).unwrap();
        assert_eq!(h1.key_id, 1);
        assert_eq!(ephemeral.active_keys(), 2);

        let mut dec0 = ct0.clone();
        ephemeral
            .open_in_place(h0.key_id, h0.nonce, aad, &h0.tag, &mut dec0)
            .unwrap();
        assert_eq!(dec0, b"ephemeral-0");
        ephemeral
            .open_in_place(
                h0_last.key_id,
                h0_last.nonce,
                aad,
                &h0_last.tag,
                &mut ct0_last,
            )
            .unwrap();
        assert_eq!(ct0_last, b"ephemeral-0-last");

        // Exhaust key 1 -> rotates to key 2 and evicts key 0 (2-slot cap).
        ephemeral
            .keys
            .read()
            .back()
            .unwrap()
            .next_counter
            .store(MAX_ENCRYPTIONS_PER_KEY, Ordering::Relaxed);
        let mut ct2 = b"ephemeral-2".to_vec();
        let h2 = ephemeral.seal_for_epoch(0, aad, &mut ct2).unwrap();
        assert_eq!(h2.key_id, 2);
        assert_eq!(ephemeral.active_keys(), 2);

        assert_eq!(
            ephemeral.open_in_place(h0.key_id, h0.nonce, aad, &h0.tag, &mut ct0),
            Err(OpenError::Expired)
        );
        assert_eq!(
            ephemeral.open_in_place(99, h2.nonce, aad, &h2.tag, &mut ct2.clone()),
            Err(OpenError::Corrupt)
        );
        ephemeral
            .open_in_place(h1.key_id, h1.nonce, aad, &h1.tag, &mut ct1)
            .unwrap();
        assert_eq!(ct1, b"ephemeral-1");
        ephemeral
            .open_in_place(h2.key_id, h2.nonce, aad, &h2.tag, &mut ct2)
            .unwrap();
        assert_eq!(ct2, b"ephemeral-2");
    }

    #[test]
    fn concurrent_seal_open_and_purge_maintain_epoch_invariants() {
        let policy = TtlPolicy::new(Duration::from_secs(10)).unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let ttl = Ttl::new(policy, clock);
        let ring = EpochKeyRing::new(Some(ttl.clone()));
        let barrier = Barrier::new(5);
        let done = AtomicBool::new(false);
        let opened = AtomicUsize::new(0);
        let expired = AtomicUsize::new(0);

        let verify_open = |epoch: u64, hdr: &SealedHeader, aad: &[u8], ct: &[u8], plain: &[u8]| {
            let mut buf = ct.to_vec();
            match ring.open_in_place(hdr.key_id, hdr.nonce, aad, &hdr.tag, &mut buf) {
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
                                assert_eq!(hdr.key_id, epoch);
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
