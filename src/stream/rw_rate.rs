//! Rate tracking for [`Read`] and [`Write`] implementers.
//!
//! [`Read`]: std::io::Read
//! [`Write`]: std::io::Write

use std::io::{Read, Write};

use crate::{stat::Stat, time::MonoTime};

/// Tracking for a [`Read`] and/or [`Write`] implementer.
///
/// [`Read`]: Read
/// [`Write`]: Write
pub struct RWTrack<const N: usize, T> {
    rw: T,

    w_total: usize,
    w_stat: Stat<N, f64>, // bytes per seconds

    r_total: usize,
    r_stat: Stat<N, f64>, // bytes per seconds
}

impl<const N: usize, T> RWTrack<N, T> {
    /// Create a new [`RWRate`] tracking the reads and/or writes of the given `T`.
    pub fn new(rw: T) -> RWTrack<N, T> {
        RWTrack {
            rw,

            w_total: 0,
            w_stat: Stat::new(),

            r_total: 0,
            r_stat: Stat::new(),
        }
    }

    /// Gets the total number of bytes read.
    pub fn read_total(&self) -> usize {
        self.r_total
    }

    /// Gets a [`Stat`] (in units of bytes/sec) on the rates of reads.
    pub fn read_stats(&self) -> Stat<N, f64> {
        self.r_stat
    }

    /// Gets the total number of bytes written.
    pub fn write_total(&self) -> usize {
        self.w_total
    }

    /// Gets a [`Stat`] (in units of bytes/sec) on the rates of writes.
    pub fn write_stat(&self) -> Stat<N, f64> {
        self.w_stat
    }
}

impl<const N: usize, T> Read for RWTrack<N, T>
where
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let start = MonoTime::now()?;
        let n = self.rw.read(buf)?;
        let dt = start.since()?;

        self.r_total += n;
        self.r_stat.add_sample(n as f64 / dt.as_secs_f64());

        Ok(n)
    }
}

impl<const N: usize, T> Write for RWTrack<N, T>
where
    T: Write,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let start = MonoTime::now()?;
        let n = self.rw.write(buf)?;
        let dt = start.since()?;

        self.w_total += n;
        self.w_stat.add_sample(n as f64 / dt.as_secs_f64());

        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.rw.flush()
    }
}
