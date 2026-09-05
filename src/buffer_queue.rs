//! Some utility for working with sequences of bytes which we consume from one end and expand from
//! the other.
//!
//! NOTE: Currently this module involves quite a bit of memory copying/cloning, which is inherently
//! inefficiant. While yes, it prevents us from using a double buffer system for rollbacks, it
//! leaves room for improvement. Activity for a (less busy) rainy day ig.

use std::{borrow::Cow, collections::VecDeque};

/// A queue-like type for buffers of elements which are frequently appended to the back and removed
/// from the front in chunks. This type works by first copying items out and advancing a cursor,
/// which can then be used to truncate the stored data or undo the consumption, which can be used to
/// retry operation after attaining more data.
#[derive(Debug, Clone)]
pub struct BufferQueue<T> {
    /// Tracked length quantity since theres no point in the length being an O(n) operation.
    len: usize,

    /// A [`VecDeque`] of [`Vec`]s, which represent our whole buffer, each sub-[`Vec`] is itself a
    /// buffer we've been given.
    ///
    /// [`VecDeque`]: VecDeque
    /// [`Vec`]: Vec
    queue: VecDeque<Vec<T>>,

    /// Cursor on the scale of buffers, for each increment to this variable past `0` we look at the
    /// next buffer in the `queue` [`VecDeque`].
    ///
    /// [`VecDeque`]: VecDeque
    buffer_cursor: usize,

    /// Cursor on the scale of bytes _within_ the buffer decided by `buffer_cursor`, so
    /// `BufferQueue { buffer_cursor: 2, byte_cursor: 4, .. }` would mean fifth byte of the third
    /// buffer (since both would be zero-indexed).
    byte_cursor: usize,
}

impl<T> BufferQueue<T>
where
    T: Clone,
{
    /// Create a new empty [`BufferQueue`].
    ///
    /// [`BufferQueue`]: BufferQueue
    pub fn new() -> BufferQueue<T> {
        BufferQueue {
            len: 0,
            queue: VecDeque::new(),
            buffer_cursor: 0,
            byte_cursor: 0,
        }
    }

    /// Get the length of the buffer.
    pub fn len(&self) -> usize {
        self.len
    }

    /// "stitch" a new "patch" into the [`BufferQueue`], appending the new elements to the back. The
    /// given [`Vec`] will not be modified to copied, and is instead placed as is in the internal
    /// [`VecDeque`] as an element.
    ///
    /// [`BufferQueue`]: BufferQueue
    /// [`VecDeque`]: VecDeque
    /// [`Vec`]: Vec
    pub fn stitch(&mut self, patch: Vec<T>) {
        self.len += patch.len();
        self.queue.push_back(patch);
    }

    /// Commit changes proposed by calls to [`look`], truncating the front end of the
    /// [`BufferQueue`].
    ///
    /// [`look`]: BufferQueue::look
    /// [`BufferQueue`]: BufferQueue
    pub fn clip(&mut self) {
        for _ in 0..self.buffer_cursor {
            self.queue.pop_front();
        }

        self.buffer_cursor = 0;

        if self.byte_cursor != 0 {
            if let Some(v) = self.queue.get_mut(0) {
                *v = v[self.byte_cursor..].to_vec();
            }
        }

        self.byte_cursor = 0;
    }

    /// Undo all [`look`] operations, calling [`clip`] right after this function is a no-op.
    ///
    /// [`look`]: BufferQueue::look
    /// [`clip`]: BufferQueue::clip
    pub fn undo(&mut self) {
        self.buffer_cursor = 0;
        self.byte_cursor = 0;

        self.len = self.queue.iter().map(|v| v.len()).sum();
    }

    /// "look" at the front `len` bytes of the the [`BufferQueue`], marking that many for removal
    /// from the [`BufferQueue`] later with [`clip`]
    ///
    /// [`BufferQueue`]: BufferQueue
    /// [`clip`]: BufferQueue::clip
    pub fn look<'s>(&'s mut self, len: usize) -> Option<Cow<'s, [T]>> {
        if len == 0 {
            return Some(Cow::Borrowed(&[]));
        }

        let mut buf = Cow::Borrowed(&self.queue.get(self.buffer_cursor)?[self.byte_cursor..]);

        self.byte_cursor = 0;
        self.buffer_cursor += 1;

        if buf.len() < len {
            let mut owned = Vec::with_capacity(len);
            owned.append(&mut buf.into_owned());

            while owned.len() < len {
                owned.append(&mut self.queue.get(self.buffer_cursor)?.to_vec());
                self.buffer_cursor += 1;
            }

            buf = Cow::Owned(owned);
        }

        let excess = buf.len() - len;

        if excess > 0 {
            match buf {
                Cow::Borrowed(b) => {
                    buf = Cow::Borrowed(&b[..len]);
                }

                Cow::Owned(mut v) => {
                    v.truncate(len);
                    buf = Cow::Owned(v);
                }
            }

            self.buffer_cursor -= 1;
            self.byte_cursor = self.queue.get(self.buffer_cursor)?.len() - excess;
        }

        self.len -= len;
        Some(buf)
    }
}

#[cfg(test)]
mod tests {
    use crate::buffer_queue::BufferQueue;

    #[test]
    fn lengths() {
        let mut buf = BufferQueue::new();

        assert_eq!(0, buf.len());

        buf.stitch(vec![1, 2, 3]);

        assert_eq!(3, buf.len());
        assert!(buf.look(2).is_some());
        assert_eq!(1, buf.len());

        buf.stitch(vec![1]);

        assert_eq!(2, buf.len());

        buf.stitch(vec![1, 2, 3, 4]);

        assert_eq!(6, buf.len());

        buf.clip();

        assert_eq!(6, buf.len());

        assert!(buf.look(4).is_some());
        assert_eq!(2, buf.len());

        buf.undo();

        assert_eq!(6, buf.len());
    }
}
