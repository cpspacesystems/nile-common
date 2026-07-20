//! Rate tracking for [`Read`] and [`Write`] implementers.
//!
//! [`Read`]: std::io::Read
//! [`Write`]: std::io::Write

use crate::{stat::Stat, time::MonoTime};
use std::{
    fmt::Display,
    io::{Read, Write},
};

/// Transfer tracking for a [`Read`] and/or [`Write`] implementer. This struct forwards the backing
/// type `T`'s [`Read`] and/or [`Write`] implementations while recording the time of the transfers
/// and quantity transfered each time.
///
/// [`Read`]: Read
/// [`Write`]: Write
pub struct RWTrack<const N: usize, T> {
    /// The [`Read`] and/or [`Write`] implementor.
    ///
    /// [`Read`]: Read
    /// [`Write`]: Write
    rw: T,

    /// Total bytes written.
    w_total: usize,
    /// Stats on write rates, bytes per second.
    w_stat: Stat<N, f64>,

    /// Total bytes read.
    r_total: usize,
    /// Stats on read rates, bytes per second.
    r_stat: Stat<N, f64>,
}

impl<const N: usize, T> RWTrack<N, T> {
    /// Create a new [`RWTrack`] tracking the reads and/or writes of the given `T`.
    ///
    /// [`RWTrack`]: RWTrack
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

/// A rate of byte transfer per second. The [`Display`] implementation chooses a display unit based
/// on the magnitude of the rate.
///
/// [`Display`]: Display
#[derive(Debug, PartialEq, PartialOrd, Clone, Copy, Default)]
pub struct ByteRate(f64);

/// A quantity of bytes. The [`Display`] implementation chooses a display unit based on the
/// magnitude of the quantity.
///
/// [`Display`]: Display
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Default)]
pub struct ByteQuantity(usize);

/// Units for bytes (base of 1024, not 1000). The value of the variants is the exponent to raise
/// 1024 to get the unit (e.g. `MigiByte = 2`, 1024^2 bytes is a MiB).
pub enum ByteUnit {
    Bytes = 0,
    KiliByte = 1,
    MigiByte = 2,
    GigiByte = 3,
    TebiByte = 4,
}

impl ByteUnit {
    /// The largest unit that [`ByteUnit`] can represent.
    ///
    /// [`ByteUnit`]: ByteUnit
    const MAX: ByteUnit = ByteUnit::GigiByte;

    /// Create a new [`ByteUnit`] given the exponent applied to a singular byte which represents that
    /// unit, e.g. 1024 bytes ^ 2 is a migibyte, 1024 bytes ^ 3 is a gigibyte.
    ///
    /// [`ByteUnit`]: ByteUnit
    pub fn from_exponent(base: i32) -> Option<ByteUnit> {
        match base {
            0 => Some(ByteUnit::Bytes),
            1 => Some(ByteUnit::KiliByte),
            2 => Some(ByteUnit::MigiByte),
            3 => Some(ByteUnit::GigiByte),
            4 => Some(ByteUnit::TebiByte),
            _ => None,
        }
    }
}

impl Display for ByteUnit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ByteUnit::Bytes => write!(f, "B  "),
            ByteUnit::KiliByte => write!(f, "KiB"),
            ByteUnit::MigiByte => write!(f, "MiB"),
            ByteUnit::GigiByte => write!(f, "GiB"),
            ByteUnit::TebiByte => write!(f, "TiB"),
        }
    }
}

impl Display for ByteQuantity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const BASE: f64 = 1024f64;
        let mut exp = 0;
        let mut n = self.0 as f64;

        while n > BASE && exp < ByteUnit::MAX as _ {
            n /= BASE;
            exp += 1;
        }

        let w = f
            .options()
            .get_width()
            .unwrap_or_default()
            .saturating_sub(4) as usize;

        let precision = match exp {
            0 => 0,
            _ => 2,
        };

        match ByteUnit::from_exponent(exp) {
            Some(unit) => write!(f, "{:>width$.n$} {}", n, unit, width = w, n = precision),
            None => write!(
                f,
                "{:>width$.n$} {}",
                self.0,
                ByteUnit::Bytes,
                width = w,
                n = precision
            ),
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
