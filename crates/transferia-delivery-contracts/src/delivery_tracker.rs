use std::collections::BTreeMap;

use transferia_core::sink::DeliveryId;
use crate::metrics::observation::{ObservationError, Outcome, TrackedWrite};

struct DeliveryState {
    remaining: usize,
    source_messages: u64,
    observation: Option<Box<TrackedWrite>>,
}

#[derive(Clone, Copy)]
pub enum UploadCompletion {
    Actual,
    Replayed,
}

pub struct Committed {
    pub through: DeliveryId,
    pub source_messages: u64,
}

/// Ordered completion accounting shared by durable sink actors.
pub struct DeliveryTracker {
    entries: BTreeMap<DeliveryId, DeliveryState>,
    next_received: DeliveryId,
    next_commit: DeliveryId,
}

impl DeliveryTracker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            next_received: DeliveryId::new(1),
            next_commit: DeliveryId::new(1),
        }
    }

    pub fn accept(
        &mut self,
        id: DeliveryId,
        remaining: usize,
        source_messages: u64,
        mut observation: Option<Box<TrackedWrite>>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            id == self.next_received,
            "sink delivery order violation: expected {}, got {}",
            self.next_received.get(),
            id.get()
        );
        self.next_received = self.next_received.next();
        if let Some(write) = &mut observation {
            write.initialize(remaining);
            if remaining == 0 && write.logical_finished() {
                observation = None;
            }
        }
        self.entries.insert(
            id,
            DeliveryState {
                remaining,
                source_messages,
                observation,
            },
        );
        Ok(())
    }

    pub fn complete(&mut self, id: DeliveryId, units: usize) -> anyhow::Result<()> {
        let state = self
            .entries
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("missing delivery progress {}", id.get()))?;
        state.remaining = state
            .remaining
            .checked_sub(units)
            .ok_or_else(|| anyhow::anyhow!("delivery progress underflow"))?;
        // Individual completion, before ordered take_committed: a later logical
        // write must not inherit an earlier delivery's acknowledgement delay.
        if state.remaining == 0 {
            if let Some(write) = &mut state.observation {
                if write.logical_finished() {
                    state.observation = None;
                }
            }
        }
        Ok(())
    }

    pub fn buffered(&mut self, id: DeliveryId) -> Result<(), ObservationError> {
        let state = self.entries.get_mut(&id).ok_or(ObservationError::InvalidMeasurement)?;
        if let Some(write) = &mut state.observation {
            if write.buffered() {
                state.observation = None;
            }
        }
        Ok(())
    }

    /// Separate pre-journal observation coverage, attached to the same business
    /// entry. Replayed durability is explicit and never an actual-upload sample.
    pub fn uploaded(&mut self, id: DeliveryId, units: usize, completion: UploadCompletion) -> Result<(), ObservationError> {
        let state = self.entries.get_mut(&id).ok_or(ObservationError::InvalidMeasurement)?;
        if let Some(write) = &mut state.observation {
            if write.uploaded(units, matches!(completion, UploadCompletion::Replayed)) {
                state.observation = None;
            }
        }
        Ok(())
    }

    pub fn abandon_observations(&mut self, outcome: Outcome) {
        for state in self.entries.values_mut() {
            if let Some(mut write) = state.observation.take() {
                write.abandon(outcome);
            }
        }
    }

    pub fn take_committed(&mut self) -> Option<Committed> {
        let mut through = None;
        let mut source_messages = 0_u64;
        while self
            .entries
            .get(&self.next_commit)
            .is_some_and(|state| state.remaining == 0)
        {
            let state = self.entries.remove(&self.next_commit)?;
            source_messages = source_messages.saturating_add(state.source_messages);
            through = Some(self.next_commit);
            self.next_commit = self.next_commit.next();
        }
        through.map(|through| Committed {
            through,
            source_messages,
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for DeliveryTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "tests/delivery_tracker.rs"]
mod tests;
