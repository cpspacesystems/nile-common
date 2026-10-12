//! For keeping records on [`Value`]s over [`Stream`]s.
//!
//! [`Value`]: Value
//! [`Stream`]: crate::comms::stream::raw::Stream

use crate::{
    comms::stream::raw::{DecHandle, Value, ValueUpdate},
    stat::Stat,
    time::MonoTime,
};
use std::{collections::BTreeMap, time::Duration};

/// A record of values, recreated from [`ValueUpdate`]s, which tracks extra information about sample
/// rates.
///
/// [`ValueUpdate`]: ValueUpdate
pub struct ValueRecord<const N: usize> {
    values: BTreeMap<DecHandle, MeasuredValue<N>>,
}

/// A singular entry in a [`ValueRecord`].
///
/// [`ValueRecord`]: ValueRecord
struct MeasuredValue<const N: usize> {
    value: Value,
    last_time: MonoTime,
    stat: Stat<N, Duration>,
    total_updates: u64,
}

impl<const N: usize> ValueRecord<N> {
    /// Create a new empty [`ValueRecord`].
    ///
    /// [`ValueRecord`]: ValueRecord
    pub fn new() -> ValueRecord<N> {
        ValueRecord {
            values: BTreeMap::new(),
        }
    }

    /// Update a [`Value`] in this [`ValueRecord`].
    ///
    /// [`Value`]: Value
    /// [`ValueRecord`]: ValueRecord
    pub fn update(&mut self, update: ValueUpdate) {
        if let Some(entry) = self.values.get_mut(&update.dec_handle) {
            entry
                .stat
                .add_sample(update.timestamp.delta(&entry.last_time));

            entry.value = update.value;
            entry.last_time = update.timestamp;
            entry.total_updates += 1;
            return;
        }

        let mv = MeasuredValue {
            value: update.value,
            last_time: update.timestamp,
            stat: Stat::new(),
            total_updates: 1,
        };

        let _ = self.values.insert(update.dec_handle, mv);
    }

    /// Get the current [`Value`] of a given [`DecHandle`].
    ///
    /// [`Value`]: Value
    /// [`DecHandle`]: DecHandle
    pub fn get(&self, handle: DecHandle) -> Option<&Value> {
        self.values.get(&handle).map(|mv| &mv.value)
    }

    /// Get the average period of sampling (based on [`ValueUpdate`] timestamps) in the last `N`
    /// samples.
    ///
    /// [`ValueUpdate`]: ValueUpdate
    pub fn period_average(&self, handle: DecHandle) -> Option<Duration> {
        self.values.get(&handle).and_then(|mv| mv.stat.average())
    }

    /// Get the maximum observed period of sampling (based on [`ValueUpdate`] timestamps) in the
    /// last `N` samples.
    ///
    /// [`ValueUpdate`]: ValueUpdate
    pub fn period_max(&self, handle: DecHandle) -> Option<&Duration> {
        self.values.get(&handle).and_then(|mv| mv.stat.window_max())
    }

    pub fn total_updates(&self, handle: DecHandle) -> Option<u64> {
        self.values.get(&handle).map(|mv| mv.total_updates)
    }
}
