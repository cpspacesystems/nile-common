//! Mirroring for [`Read`]/[`Write`] instances intended mostly for recording a given [`Read`]
//! instance to a file for replay later. The format of these recordings is custom but documented in
//! this module.
//!
//! Use [`ReadMirror`] to record reads from a device and [`WriteMirror`] to mirror writes to a
//! device. If both capabilities are desireable they can be composed by having one wrap another.
//!
//! For replaying use [`MirrorImage`], which provides a [`Read`] instance.
//!
//! [`Read`]: Read
//! [`Write`]: Write
//! [`ReadMirror`]: ReadMirror
//! [`WriteMirror`]: WriteMirror

use crate::{
    buffer_queue::BufferQueue,
    stream::serial::{Deserialize, SerialError, Serialize},
    time,
};
use std::io::{self, Read, Write};

const TAG: &'static str = "Mirror";

/// A replay of a recording made by either a [`ReadMirror`] or [`WriteMirror`].
///
/// [`ReadMirror`]: ReadMirror
/// [`WriteMirror`]: WriteMirror
pub struct MirrorImage<T> {
    /// Backing device, likely a file.
    dev: T,
    /// Buffer of bytes from the device.
    buf: BufferQueue<u8>,

    /// A pending [`Reflection`], which we may not have waited enough time to read its timestamp
    /// yet.
    ///
    /// [`Reflection`]: Reflection
    pending_reflection: Option<Reflection>,

    /// Local time we initialized the mirror image.
    init_time: time::MonoTime,
    /// The first timestamp we saw in our [`Reflection`]s.
    ///
    /// [`Reflection`]: Reflection
    reflection_init_time: time::MonoTime,

    /// Buffer of bytes from reflections which we have already waited long enough for, this is where
    /// bytes are taken from to fulfill read calls.
    read_buf: BufferQueue<u8>,
}

impl<T> MirrorImage<T>
where
    T: Read,
{
    /// Create a new [`MirrorImage`] with the given device to read from. The given device must
    /// follow the format of this module, and will only work correctly with data in that format,
    /// i.e. it should probably be a file made by either a [`ReadMirror`] or [`WriteMirror`].
    ///
    /// [`MirrorImage`]: MirrorImage
    /// [`ReadMirror`]: ReadMirror
    /// [`WriteMirror`]: WriteMirror
    pub fn init(dev: T) -> io::Result<Self> {
        let mut this = Self {
            dev,
            buf: BufferQueue::new(),
            pending_reflection: None,
            init_time: time::MonoTime::now()?,
            reflection_init_time: time::MonoTime::default(),
            read_buf: BufferQueue::new(),
        };

        let reflection = match this.read_reflection()? {
            Some(r) => r,
            None => {
                warning!(
                    TAG,
                    "`MirrorImage` created using device with no `Reflections`?"
                );
                return Ok(this);
            }
        };

        this.reflection_init_time = reflection.timestamp;
        this.pending_reflection = Some(reflection);
        Ok(this)
    }

    // Read a [`Reflection`].
    //
    // [`Reflection`]: Reflection
    fn read_reflection(&mut self) -> io::Result<Option<Reflection>> {
        match Reflection::deserialize(&mut self.buf) {
            Ok(r) => {
                self.buf.clip();
                return Ok(Some(r));
            }

            Err(SerialError::UnexpectedEnd) => {}

            Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidInput, e)),
        };

        const READ_LEN: usize = 512;

        let mut temp_buf = vec![0u8; READ_LEN];
        let n = self.dev.read(&mut temp_buf)?;

        if n == 0 {
            return Ok(None);
        }

        self.buf.stitch(temp_buf);
        self.read_reflection()
    }

    /// Read out bytes from `read_buf` and remove them from `read_buf`.
    fn read_from_read_buf(&mut self, buf: &mut [u8]) -> usize {
        let n = buf.len().min(self.read_buf.len());
        let look = self
            .read_buf
            .look(n)
            .expect("Should get some data")
            .into_owned();

        self.read_buf.clip();
        buf[..n].clone_from_slice(&look[..n]);
        look.len()
    }
}

impl<T> Read for MirrorImage<T>
where
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.pending_reflection {
            None => match self.read_reflection()? {
                Some(r) => {
                    self.pending_reflection = Some(r);
                    self.read(buf)
                }

                None => Ok(self.read_from_read_buf(buf)),
            },

            Some(ref reflection) => {
                let reflection_time = reflection.timestamp.delta(&self.reflection_init_time);
                let local_time = self.init_time.since()?;

                // wait for as long as original source
                if reflection_time >= local_time {
                    return Ok(self.read_from_read_buf(buf));
                }

                self.read_buf.stitch(reflection.data.to_owned());
                self.pending_reflection = None;

                // we got a reflection but it wasn't as many bytes as requested
                if self.read_buf.len() < buf.len() {
                    return self.read(buf);
                }

                Ok(self.read_from_read_buf(buf))
            }
        }
    }
}

/// Automatic mirroring of a device `T` to a mirror device `Mirror`, which will become a record of
/// all data read off of the `T` device. The `N` parameter is the number of bytes we keep in memory
/// before writing to the mirror device, set to zero for no buffering.
///
/// The serial format of recordings is a 64-bit unsigned nanosecond timestamp, followed by a 32-bit
/// unsigned length, followed by a number of bytes indicated by that length, repeated until the end
/// of the recording.
///
/// `
/// | Timestamp: u64 | Length: u32 | buf[0]: u8 | buf[1]: u8 | ... | buf[length - 1]: u8 |
/// `
pub struct ReadMirror<T, Mirror, const N: usize>
where
    Mirror: Write,
{
    dev: T,
    mirror: MirrorBuffer<Mirror, N>,
}

/// Automatic mirroring of a device `T` to a mirror device `Mirror`, which will become a record of
/// all data written to the `T` device. The recorded format as well as the `N` parameter is the same
/// as [`ReadMirror`], see the docs on [`ReadMirror`] for more info.
///
/// [`ReadMirror`]: ReadMirror
pub struct WriteMirror<T, Mirror, const N: usize>
where
    Mirror: Write,
{
    dev: T,
    mirror: MirrorBuffer<Mirror, N>,
}

impl<T, Mirror, const N: usize> ReadMirror<T, Mirror, N>
where
    Mirror: Write,
{
    /// Create a new [`ReadMirror`] mirroring the given `dev` to `mirror` on reads.
    ///
    /// [`ReadMirror`]: ReadMirror
    pub fn new(dev: T, mirror: Mirror) -> Self {
        Self {
            dev,
            mirror: MirrorBuffer {
                mirror,
                reflections: Vec::new(),
            },
        }
    }
}

impl<T, Mirror, const N: usize> WriteMirror<T, Mirror, N>
where
    Mirror: Write,
{
    /// Create a new [`WriteMirror`] mirroring the given `dev` to `mirror` on writes.
    ///
    /// [`WriteMirror`]: WriteMirror
    pub fn new(dev: T, mirror: Mirror) -> Self {
        Self {
            dev,
            mirror: MirrorBuffer {
                mirror,
                reflections: Vec::new(),
            },
        }
    }
}

/// A buffer of [`Reflection`]s which record up to a maximum size `N` and then flushes to the mirror
/// device. This struct also flushes to the device when dropped.
///
/// [`Reflection`]: Reflection
struct MirrorBuffer<T, const N: usize>
where
    T: Write,
{
    mirror: T,
    reflections: Vec<Reflection>,
}

/// A single read performed from the primary device.
#[derive(Debug, PartialEq, Eq)]
struct Reflection {
    timestamp: time::MonoTime,
    data: Vec<u8>,
}

impl<T, const N: usize> MirrorBuffer<T, N>
where
    T: Write,
{
    /// Collect a read or write as a [`Reflection`], and record all [`Reflection`]s to the mirror
    /// device if exceeding our memory target.
    ///
    /// [`Reflection`]: Reflection
    fn reflect(&mut self, buf: Vec<u8>) -> io::Result<()> {
        let reflection = Reflection {
            timestamp: time::MonoTime::now()?,
            data: buf.to_vec(),
        };

        self.reflections.push(reflection);

        if self.reflections_serial_size() > N {
            self.record_reflections()?;
        }

        Ok(())
    }

    /// Write [`Reflection`]s in memory to the mirror device.
    ///
    /// [`Reflection`]: Reflection
    fn record_reflections(&mut self) -> io::Result<()> {
        let buf: Vec<u8> = self
            .reflections
            .iter()
            .flat_map(Reflection::serialize)
            .collect();
        self.reflections.clear();
        self.mirror.write_all(&buf)
    }

    /// Get the total size that all current [`Reflection`]s would take up when serialized.
    ///
    /// [`Reflection`]: Reflection
    fn reflections_serial_size(&self) -> usize {
        self.reflections.iter().map(Reflection::serial_size).sum()
    }
}

impl<T, Mirror, const N: usize> Read for ReadMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.dev.read(buf)?;
        self.mirror.reflect(buf.to_vec())?;
        Ok(n)
    }
}

impl<T, Mirror, const N: usize> Write for ReadMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.dev.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.dev.flush()
    }
}

impl<T, Mirror, const N: usize> Read for WriteMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.dev.read(buf)
    }
}

impl<T, Mirror, const N: usize> Write for WriteMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.mirror.reflect(buf.to_vec())?;
        self.dev.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.mirror.record_reflections()?;
        self.dev.flush()
    }
}

impl<T, const N: usize> Drop for MirrorBuffer<T, N>
where
    T: Write,
{
    fn drop(&mut self) {
        if let Err(e) = self.record_reflections() {
            error!(TAG, "Failed to save reflections while dropping: {e}");
        }

        if let Err(e) = self.mirror.flush() {
            error!(TAG, "Failed to flush mirror device while dropping: {e}");
        }
    }
}

impl Reflection {
    /// Get the size that this [`Reflection`] will take up once serialized, which is the number of
    /// reflected bytes plus some overhead for timestamps and lengths.
    ///
    /// [`Reflection`]: Reflection
    fn serial_size(&self) -> usize {
        size_of_val(&self.timestamp) + size_of::<u32>() + self.data.len()
    }
}

impl Serialize for Reflection {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.timestamp.serialize();
        buf.append(&mut self.data.serialize());
        buf
    }
}

impl Deserialize for Reflection {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        Ok(Self {
            timestamp: time::MonoTime::deserialize(buf)?,
            data: Vec::deserialize(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        buffer_queue::BufferQueue,
        rw_mirror::{MirrorImage, ReadMirror, Reflection, WriteMirror},
        stream::serial::{Deserialize, Serialize},
        time,
    };
    use std::io::{Read, Write};

    #[test]
    fn reflection_serial_roundtrip() {
        let reflections = [
            Reflection {
                timestamp: time::MonoTime::now().unwrap(),
                data: vec![12, 24, 56, 129, 43, 230],
            },
            Reflection {
                timestamp: time::MonoTime::now().unwrap(),
                data: vec![12, 24, 90],
            },
        ];

        for r in reflections {
            let mut buf = BufferQueue::new();
            buf.stitch(r.serialize());
            assert_eq!(r, Reflection::deserialize(&mut buf).unwrap());
        }
    }

    #[test]
    fn read_mirroring() {
        let original_device: Vec<u8> = vec![1, 2, 3, 4, 5, 6, 7, 8];
        let mirror_device: Vec<u8> = Vec::new();
        let mut r_mirror: ReadMirror<&[u8], Vec<u8>, 0> =
            ReadMirror::new(&original_device[..], mirror_device);

        let mut buf = [0u8; 2];
        assert_eq!(2, r_mirror.read(&mut buf).unwrap());
        assert_eq!([1, 2], buf);

        let mut buf = [0u8; 4];
        assert_eq!(4, r_mirror.read(&mut buf).unwrap());
        assert_eq!([3, 4, 5, 6], buf);

        let mut buf = [0u8; 1];
        assert_eq!(1, r_mirror.read(&mut buf).unwrap());
        assert_eq!([7], buf);

        let mut buf = [0u8; 1];
        assert_eq!(1, r_mirror.read(&mut buf).unwrap());
        assert_eq!([8], buf);

        let mut buf = [0u8; 1];
        assert_eq!(0, r_mirror.read(&mut buf).unwrap());
        assert_eq!([0], buf);

        let mut image = MirrorImage::init(&r_mirror.mirror.mirror[..]).unwrap();

        let mut buf = [0u8; 8];
        let mut n = 0;

        loop {
            n += image.read(dbg!(&mut buf[n..])).unwrap();

            if n >= buf.len() {
                break;
            }
        }

        assert_eq!(&original_device[..], &buf);
    }

    #[test]
    fn write_mirroring() {
        let original_device: Vec<u8> = Vec::new();
        let mirror_device: Vec<u8> = Vec::new();
        let mut w_mirror: WriteMirror<Vec<u8>, Vec<u8>, 0> =
            WriteMirror::new(original_device, mirror_device);

        w_mirror.write(&[1, 2, 3]).unwrap();
        w_mirror.write(&[1]).unwrap();
        w_mirror.write(&[1, 2]).unwrap();

        let mut image = MirrorImage::init(&w_mirror.mirror.mirror[..]).unwrap();

        let mut buf = [0u8; 6];
        let mut n = 0;

        loop {
            n += image.read(dbg!(&mut buf[n..])).unwrap();

            if n >= buf.len() {
                break;
            }
        }

        assert_eq!(&[1, 2, 3, 1, 1, 2], &buf);
    }
}
