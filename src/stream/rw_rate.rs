//! Rate tracking for [`Read`] and [`Write`] implementers.
//!
//! [`Read`]: std::io::Read
//! [`Write`]: std::io::Write

use std::{
    fmt::Display,
    io::{Read, Write},
};

use crate::{stat::Stat, time::MonoTime};

/// Units for bytes (base of 1024, not 1000). The value of the variants is the exponent to raise
/// 1024 to get the unit (e.g. `MigiByte = 2`, 1024^2 bytes is a MiB).
pub enum ByteUnit {
    Bytes = 0,
    KiliByte = 1,
    MigiByte = 2,
    GigiByte = 3,
}

impl ByteUnit {
    const MAX: ByteUnit = ByteUnit::GigiByte;

    pub fn from_exponent(base: i32) -> Option<ByteUnit> {
        match base {
            0 => Some(ByteUnit::Bytes),
            1 => Some(ByteUnit::KiliByte),
            2 => Some(ByteUnit::MigiByte),
            3 => Some(ByteUnit::GigiByte),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, PartialOrd, Clone, Copy)]
pub struct ByteRate(f64);

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
pub struct ByteQuantity(usize);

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
    pub fn read_total(&self) -> ByteQuantity {
        ByteQuantity(self.r_total)
    }

    /// Gets the rate of reads.
    pub fn read_rate(&self) -> ByteRate {
        ByteRate(self.r_stat.average().unwrap_or_default())
    }

    /// Gets the total number of bytes written.
    pub fn write_total(&self) -> ByteQuantity {
        ByteQuantity(self.w_total)
    }

    /// Gets the rate of writes.
    pub fn write_rate(&self) -> ByteRate {
        ByteRate(self.w_stat.average().unwrap_or_default())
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

impl Display for ByteUnit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ByteUnit::Bytes => write!(f, "B  "),
            ByteUnit::KiliByte => write!(f, "KiB"),
            ByteUnit::MigiByte => write!(f, "MiB"),
            ByteUnit::GigiByte => write!(f, "GiB"),
        }
    }
}

impl Display for ByteQuantity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const BASE: usize = 1024;
        let mut exp = 0;
        let mut n = self.0;

        while n > BASE && exp < ByteUnit::MAX as _ {
            n /= BASE;
            exp += 1;
        }

        let w = f
            .options()
            .get_width()
            .unwrap_or_default()
            .saturating_sub(4) as usize;

        match ByteUnit::from_exponent(exp) {
            Some(unit) => write!(f, "{:>width$} {}", n, unit, width = w),
            None => write!(f, "{:>width$} {}", self.0, ByteUnit::Bytes, width = w),
        }
    }
}

impl Display for ByteRate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const BASE: f64 = 1024f64;
        let mut exp = 0;
        let mut n = self.0;

        while n > BASE && exp < ByteUnit::MAX as _ {
            n /= BASE;
            exp += 1;
        }

        let w = f
            .options()
            .get_width()
            .unwrap_or_default()
            .saturating_sub(6) as usize;

        match ByteUnit::from_exponent(exp) {
            Some(unit) => write!(f, "{:>width$.2} {}/s", n, unit, width = w),
            None => write!(f, "{:>width$.2} {}/s", self.0, ByteUnit::Bytes, width = w),
        }
    }
}
