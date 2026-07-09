//! NILE standard timekeeping and timestamping.

use crate::{buffer_queue::BufferQueue, stream::serial};
use libc::CLOCK_MONOTONIC;
use std::{io, time::Duration};

/// Convert nanoseconds to seconds.
#[inline]
pub const fn seconds(nsec: u64) -> f64 {
    nsec as f64 / 1_000_000_000f64
}

/// A monotonic clock time, explicitly converted from a C `timespec` for reimplementation in other
/// languages.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Default)]
pub struct MonoTime(pub(crate) u64);

impl MonoTime {
    /// Get the current time as a [`MonoTime`]. Note that this has little meaning on its own, and
    /// should be compared to other [`MonoTime`]s.
    ///
    /// [`MonoTime`]: MonoTime
    pub fn now() -> io::Result<MonoTime> {
        let mut ts: libc::timespec = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };

        unsafe {
            if libc::clock_gettime(CLOCK_MONOTONIC, &raw mut ts) != 0 {
                return Err(io::Error::last_os_error());
            }
        }

        let nsec = ts.tv_nsec as u64 + 1_000_000_000u64 * ts.tv_sec as u64;

        Ok(MonoTime(nsec))
    }

    /// Get this [`MonoTime`] as a quantity of seconds from an arbitrary starting point.
    ///
    /// [`MonoTime`]: MonoTime
    #[inline]
    pub fn seconds(&self) -> f64 {
        seconds(self.0)
    }

    /// Get this [`MonoTime`] as a whole number microseconds quantity from an arbitrary starting
    /// point.
    ///
    /// [`MonoTime`]: MonoTime
    #[inline]
    pub fn micros(&self) -> u64 {
        self.0 / 1000
    }

    /// Gets the absolute difference between the two [`MonoTime`]s in nanoseconds.
    ///
    /// [`MonoTime`]: MonoTime
    #[inline]
    pub fn delta(&self, other: &MonoTime) -> Duration {
        Duration::from_nanos(self.0.max(other.0) - self.0.min(other.0))
    }

    /// Get the time since this [`MonoTime`] in nanoseconds.
    ///
    /// [`MonoTime`]: MonoTime
    #[inline]
    pub fn since(&self) -> io::Result<Duration> {
        Ok(MonoTime::now()?.delta(self))
    }
}

impl serial::Deserialize for MonoTime {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, serial::SerialError> {
        Ok(MonoTime(u64::deserialize(buf)?))
    }
}

impl serial::Serialize for MonoTime {
    fn serialize(&self) -> Vec<u8> {
        self.0.serialize()
    }
}
