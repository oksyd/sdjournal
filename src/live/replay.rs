use crate::cursor::{Cursor, SdJournalEntryKey, same_entry};
use crate::entry::EntryRef;
use crate::error::{LimitKind, Result, SdJournalError};
use crate::filter::Filter;
use crate::journal::Journal;
use crate::query::JournalIter;
use std::collections::VecDeque;

struct ReplayBudget {
    limit: usize,
    remaining: usize,
}

pub(super) struct ReplayState {
    journal: Journal,
    budget: Option<ReplayBudget>,
    // Keep subscription state small while retaining the concrete iterator type.
    iter: Box<JournalIter>,
    buffered: VecDeque<EntryRef>,
    retry: bool,
}

pub(super) enum ReplayStep {
    Batch {
        entries: Vec<EntryRef>,
        exhausted: bool,
    },
    Retry,
    EntryError(SdJournalError),
}

impl ReplayState {
    pub(super) fn new(
        journal: Journal,
        filter: &Filter,
        after_cursor: Option<Cursor>,
        since_realtime: Option<u64>,
    ) -> Result<Self> {
        let mut query = journal.query_with_filter(filter.clone());
        if let Some(since) = since_realtime {
            query.since_realtime(since);
        }
        if let Some(cursor) = after_cursor {
            query.after_cursor(cursor);
        }
        // Resolve the starting cursor once, before registering the subscription. A previous
        // batch's source may be vacuumed later without invalidating the remaining iterator.
        let iter = Box::new(query.into_iter()?);
        Ok(Self {
            budget: journal
                .inner
                .config
                .max_live_replay_entries
                .map(|limit| ReplayBudget {
                    limit,
                    remaining: limit,
                }),
            journal,
            iter,
            buffered: VecDeque::new(),
            retry: false,
        })
    }

    pub(super) fn collect_batch(&mut self, batch_size: usize) -> Result<ReplayStep> {
        let limit = match &self.budget {
            Some(ReplayBudget {
                limit,
                remaining: 0,
            }) => {
                return Err(SdJournalError::LimitExceeded {
                    kind: LimitKind::LiveReplayEntries,
                    limit: *limit as u64,
                });
            }
            Some(budget) => batch_size.min(budget.remaining),
            None => batch_size,
        };

        // A completed non-final batch always leaves one lookahead entry. Keep it and any
        // partial batch across a retry so the restart cursor never skips an undelivered item.
        if self.retry {
            self.iter.resume_replay(self.buffered.back())?;
        }
        while self.buffered.len() <= limit {
            match self.iter.next() {
                Some(Ok(entry)) => {
                    self.retry = false;
                    self.buffered.push_back(entry);
                }
                Some(Err(
                    err @ (SdJournalError::Io { .. }
                    | SdJournalError::Transient { .. }
                    | SdJournalError::PermissionDenied { .. }),
                )) => {
                    if self.retry {
                        return Err(err);
                    }
                    self.retry = true;
                    return Ok(ReplayStep::Retry);
                }
                Some(Err(err)) => return Ok(ReplayStep::EntryError(err)),
                None => break,
            }
        }
        let count = limit.min(self.buffered.len());
        if let Some(budget) = &mut self.budget {
            budget.remaining -= count;
        }
        let entries = self.buffered.drain(..count).collect();
        Ok(ReplayStep::Batch {
            entries,
            exhausted: self.buffered.is_empty(),
        })
    }

    // On a failed retry the buffer contains only the prefix preceding the failed read.
    // A budget error, in contrast, leaves a lookahead item beyond the requested limit.
    pub(super) fn take_undelivered(&mut self) -> Vec<EntryRef> {
        if let Some(budget) = &self.budget {
            self.buffered.truncate(budget.remaining);
        }
        std::mem::take(&mut self.buffered).into()
    }

    pub(super) fn contains_key(&self, key: SdJournalEntryKey) -> Result<bool> {
        for info in &self.journal.inner.file_infos {
            if info.seqnum_id != key.seqnum_id {
                continue;
            }
            let file = info.open()?;
            // New live entries normally follow this snapshot's tail. Check that tail first
            // so duplicate detection does not repeatedly scan the entire replay history.
            for item in file.entry_iter(true)? {
                let meta = item?;
                if meta.seqnum < key.seqnum {
                    break;
                }
                if same_entry(&meta, &key) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}
