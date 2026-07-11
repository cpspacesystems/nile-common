//! For tracking very basic stats about a value.

use std::time::Duration;

/// Tracks a changing value of `T` over `N` samples.
#[derive(Debug, Clone, Copy)]
pub struct Stat<const N: usize, T> {
    /// Ring buffer for samples.
    samples: [T; N],

    /// Index in `samples`.
    index: usize,

    /// Whether the ring buffer is fully populated, which we know is the case the first time our
    /// `index` wraps around.
    populated: bool,
}

impl<const N: usize, T> Stat<N, T>
where
    T: Default + Copy,
{
    /// Create a new empty [`Stat`].
    ///
    /// [`Stat`]: Stat
    pub fn new() -> Stat<N, T> {
        Stat {
            samples: [T::default(); N],
            index: 0,
            populated: false,
        }
    }
}

impl<const N: usize, T> Stat<N, T> {
    /// Add a new samples `T` to the [`Stat`].
    ///
    /// [`Stat`]: Stat
    pub fn add_sample(&mut self, sample: T) {
        self.samples[self.index] = sample;
        self.index += 1;
        self.index %= N;

        // On wrap around declare populated
        if self.index == 0 {
            self.populated = true;
        }
    }

    /// Get the latest sample.
    pub fn last(&self) -> Option<&T> {
        if self.index == 0 && !self.populated {
            return None;
        }

        self.samples.get(self.index)
    }

    /// Get the current samples. The length of this slice may be less than `N` if the [`Stat`] has
    /// not yet been fully populated.
    ///
    /// [`Stat`]: Stat
    fn samples(&self) -> &[T] {
        let n = match self.populated {
            true => N,
            false => self.index,
        };

        &self.samples[..n]
    }
}

impl<const N: usize, T> Stat<N, T>
where
    T: Ord,
{
    /// Get the minimum value of `T` within the window of `N` samples.
    pub fn window_min(&self) -> Option<&T> {
        self.samples().iter().min()
    }

    /// Get the maximum value of `T` within the window of `N` samples.
    pub fn window_max(&self) -> Option<&T> {
        self.samples().iter().max()
    }
}

impl<const N: usize> Stat<N, f32> {
    pub fn average(&self) -> Option<f32> {
        let n = self.samples().len();

        if n == 0 {
            return None;
        }

        let sum: f32 = self.samples().iter().sum();
        Some(sum / n as f32)
    }
}

impl<const N: usize> Stat<N, f64> {
    pub fn average(&self) -> Option<f64> {
        let n = self.samples().len();

        if n == 0 {
            return None;
        }

        let sum: f64 = self.samples().iter().sum();
        Some(sum / n as f64)
    }
}

impl<const N: usize> Stat<N, Duration> {
    pub fn average(&self) -> Option<Duration> {
        let n = self.samples().len();

        if n == 0 {
            return None;
        }

        let sum: Duration = self.samples().iter().sum();
        Some(sum / n as u32)
    }
}
