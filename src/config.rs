use std::time::Duration;

/// Runtime mmap policy.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MmapPolicy {
    /// Map immutable files when the `mmap` feature is enabled.
    ///
    /// Currently this requires Linux file seals against writes and truncation.
    /// Ordinary files use positional reads, even if the journal header says archived.
    /// Online files additionally require [`JournalConfig::allow_mmap_online`].
    Auto,

    /// Never mmap journal files.
    ///
    /// Use this for processes with strict virtual-memory limits or deployments where mapping a
    /// large archived journal file is undesirable.
    Never,
}

/// How to handle an entry that exceeds a byte limit during a query, replay, or live read.
///
/// ```no_run
/// use sdjournal::{Journal, JournalConfig, OversizedEntryPolicy};
///
/// let config = JournalConfig {
///     oversized_entry_policy: OversizedEntryPolicy::Skip,
///     ..Default::default()
/// };
/// let journal = Journal::open_dir_with_config("/var/log/journal", config)?;
/// let entries = journal.query().collect_owned_limited(100)?;
/// # Ok::<(), sdjournal::SdJournalError>(())
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OversizedEntryPolicy {
    /// Report [`crate::SdJournalError::LimitExceeded`] to the caller.
    #[default]
    Error,

    /// Omit the entire entry and continue reading without raising the configured limits.
    ///
    /// This applies to ENTRY and DATA objects, the combined field payloads of one entry,
    /// and decompressed DATA payloads. Index and traversal limits, field counts, field name
    /// lengths, and other errors retain their usual behavior.
    ///
    /// Skipped entries do not count toward query or replay result limits. Live reads advance
    /// past them even when an entire batch is skipped. Enable `tracing` for diagnostics.
    Skip,
}

/// Behavior when a live subscription queue is full.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveQueueFullPolicy {
    /// Wait until the subscriber receives enough entries to make room.
    ///
    /// This preserves entries but can block [`crate::LiveJournal::poll_once`] or
    /// [`crate::LiveJournal::run`] when consumers are slow.
    Block,

    /// Drop the newest delivery for that subscriber and keep the subscription alive.
    ///
    /// Use this only when occasional live-entry loss is acceptable.
    DropNewest,

    /// Close the slow subscription when its queue is full.
    ///
    /// This avoids blocking the engine and does not silently drop entries.
    Disconnect,
}

/// Runtime configuration for [`crate::Journal`].
///
/// These limits are primarily defensive: they bound memory use and traversal work when reading
/// malformed, truncated, or unexpectedly large journal files.
///
/// Defaults are conservative for general-purpose readers. Increase limits only for known-good
/// deployments with unusually large entries or many journal files. Lower
/// [`JournalConfig::poll_interval`] when live tail latency matters and a platform watcher is not
/// available.
#[derive(Clone, Debug)]
pub struct JournalConfig {
    /// Maximum object size accepted from the journal file.
    ///
    /// This also bounds the total decoded field payload size of a single entry.
    pub max_object_size_bytes: u64,

    /// Maximum bytes allowed after decompressing a DATA payload.
    ///
    /// This protects callers from compressed payloads that expand unexpectedly.
    pub max_decompressed_bytes: usize,

    /// Policy for entries exceeding [`Self::max_object_size_bytes`] or
    /// [`Self::max_decompressed_bytes`]. Defaults to [`OversizedEntryPolicy::Error`].
    pub oversized_entry_policy: OversizedEntryPolicy,

    /// Maximum length of a field name.
    ///
    /// systemd field names are normally short uppercase identifiers such as `MESSAGE` or
    /// `_SYSTEMD_UNIT`.
    pub max_field_name_len: usize,

    /// Maximum number of fields accepted per entry.
    ///
    /// Entries exceeding this limit are treated as malformed or unsupported for this reader.
    pub max_fields_per_entry: usize,

    /// Maximum number of journal files included from a single scan.
    ///
    /// Discovery fails with [`crate::SdJournalError::LimitExceeded`] if this limit is exceeded.
    pub max_journal_files: usize,

    /// Maximum journal files kept open by one reader.
    ///
    /// Queries switch to a low-memory streaming merge when discovery finds more files than this
    /// limit. Set this to `1` for the lowest file-descriptor and mmap footprint.
    pub max_open_files: usize,

    /// Runtime mmap policy.
    ///
    /// Defaults to [`MmapPolicy::Never`] even when the `mmap` feature is enabled.
    pub mmap_policy: MmapPolicy,

    /// Maximum number of steps when traversing any `next_*` chain.
    ///
    /// This bounds work when following linked object chains in corrupt or adversarial files.
    pub max_object_chain_steps: usize,

    /// Maximum number of query terms (matches) accepted per query.
    ///
    /// Each unit condition counts as three exact matches. OR-group terms also count toward
    /// this limit.
    pub max_query_terms: usize,

    /// Allow [`MmapPolicy::Auto`] to map immutable snapshots marked `STATE_ONLINE`.
    ///
    /// This defaults to `false` and never permits mapping a mutable file.
    pub allow_mmap_online: bool,

    /// Whether to include `*.journal~` temporary or incomplete files during discovery.
    ///
    /// Keep this disabled unless the application explicitly wants best-effort access to temporary
    /// journal files.
    pub include_journal_tilde: bool,

    /// Polling interval used as fallback when inotify is unavailable or unreliable.
    ///
    /// This affects [`crate::LiveJournal`] latency only on fallback polling paths.
    pub poll_interval: Duration,

    /// Maximum queued live entries per subscription.
    ///
    /// Must be between 1 and [`Self::MAX_LIVE_CHANNEL_CAPACITY`] inclusive.
    /// Each subscription allocates its bounded queue at registration.
    pub live_channel_capacity: usize,

    /// Maximum entries in a live-read or historical-replay delivery batch.
    ///
    /// Replay, topology refresh, and modified-file reads are split across multiple
    /// [`crate::LiveJournal::poll_once`] cycles when more entries remain.
    /// Newly appended entries count against this batch size even when skipped.
    /// Historical filtering may inspect additional entries to find matches, including a
    /// lookahead entry. This is a batch-size limit, not a CPU-time or I/O-operation budget.
    pub max_live_batch_entries: usize,

    /// Optional maximum matching historical entries replayed for a single subscription.
    ///
    /// `None` means the replay has no total entry cap, but work is still batched by
    /// [`JournalConfig::max_live_batch_entries`] and delivered through bounded subscription queues.
    ///
    /// If more than `n` entries match, `Some(n)` delivers [`crate::SdJournalError::LimitExceeded`]
    /// after the first `n` entries and closes only the affected subscription.
    pub max_live_replay_entries: Option<usize>,

    /// Behavior when a subscription queue is full.
    pub live_queue_full_policy: LiveQueueFullPolicy,
}

impl JournalConfig {
    /// Upper bound on the number of slots allocated per live subscription.
    pub const MAX_LIVE_CHANNEL_CAPACITY: usize = 65_536;
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            max_object_size_bytes: 16 * 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
            oversized_entry_policy: OversizedEntryPolicy::Error,
            max_field_name_len: 128,
            max_fields_per_entry: 256,
            max_journal_files: 1024,
            max_open_files: 64,
            mmap_policy: MmapPolicy::Never,
            max_object_chain_steps: 1_000_000,
            max_query_terms: 64,
            allow_mmap_online: false,
            include_journal_tilde: false,
            poll_interval: Duration::from_millis(2000),
            live_channel_capacity: 64,
            max_live_batch_entries: 64,
            max_live_replay_entries: None,
            live_queue_full_policy: LiveQueueFullPolicy::Block,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_values_are_stable() {
        let cfg = JournalConfig::default();

        assert_eq!(cfg.max_object_size_bytes, 16 * 1024 * 1024);
        assert_eq!(cfg.max_decompressed_bytes, 1024 * 1024);
        assert_eq!(cfg.oversized_entry_policy, OversizedEntryPolicy::Error);
        assert_eq!(cfg.max_field_name_len, 128);
        assert_eq!(cfg.max_fields_per_entry, 256);
        assert_eq!(cfg.max_journal_files, 1024);
        assert_eq!(cfg.max_open_files, 64);
        assert_eq!(cfg.mmap_policy, MmapPolicy::Never);
        assert_eq!(cfg.max_object_chain_steps, 1_000_000);
        assert_eq!(cfg.max_query_terms, 64);
        assert!(!cfg.allow_mmap_online);
        assert!(!cfg.include_journal_tilde);
        assert_eq!(cfg.poll_interval, Duration::from_millis(2000));
        assert_eq!(cfg.live_channel_capacity, 64);
        assert_eq!(cfg.max_live_batch_entries, 64);
        assert_eq!(cfg.max_live_replay_entries, None);
        assert_eq!(cfg.live_queue_full_policy, LiveQueueFullPolicy::Block);
    }
}
