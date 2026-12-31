use bytes::{Bytes, BytesMut};

/// An ordered stream payload. Chunk boundaries are only an ownership detail.
#[derive(Debug, Clone, Default)]
pub struct StreamPayload {
    first: Bytes,
    // An empty tail keeps the common single-buffer case allocation-free.
    tail: Vec<Bytes>,
    len: usize,
    backing_bytes: usize,
}

impl StreamPayload {
    /// Copy a payload into an independent allocation for storage.
    pub fn copy_from_slice(bytes: &[u8]) -> Self {
        bytes.to_vec().into()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Charge for the owned buffers and their fragment table.
    pub fn estimated_storage_bytes(&self) -> usize {
        self.backing_bytes + self.tail.capacity() * std::mem::size_of::<Bytes>()
    }

    pub fn chunks(&self) -> impl Iterator<Item = &Bytes> + Clone {
        std::iter::once(&self.first)
            .chain(self.tail.iter())
            .filter(|chunk| !chunk.is_empty())
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    pub fn to_bytes(&self) -> Bytes {
        if self.tail.is_empty() {
            return self.first.clone();
        }
        let mut bytes = BytesMut::with_capacity(self.len);
        for chunk in self.chunks() {
            bytes.extend_from_slice(chunk);
        }
        bytes.freeze()
    }

    pub(crate) fn push_owned_block(&mut self, bytes: BytesMut) {
        self.backing_bytes += bytes.capacity();
        self.len += bytes.len();
        let bytes = bytes.freeze();
        if self.first.is_empty() {
            self.first = bytes;
        } else {
            self.tail.push(bytes);
        }
    }

    pub(crate) fn with_header(&self, header: Bytes) -> Vec<Bytes> {
        let mut chunks = Vec::with_capacity(1 + usize::from(!self.is_empty()) + self.tail.len());
        chunks.push(header);
        chunks.extend(self.chunks().cloned());
        chunks
    }
}

impl From<Vec<u8>> for StreamPayload {
    fn from(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            return Self::default();
        }
        Self {
            len: bytes.len(),
            backing_bytes: bytes.capacity(),
            first: bytes.into(),
            tail: Vec::new(),
        }
    }
}

impl PartialEq for StreamPayload {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        let mut a = self.chunks().map(Bytes::as_ref);
        let mut b = other.chunks().map(Bytes::as_ref);
        let mut left = a.next().unwrap_or_default();
        let mut right = b.next().unwrap_or_default();
        while !left.is_empty() && !right.is_empty() {
            let n = left.len().min(right.len());
            if left[..n] != right[..n] {
                return false;
            }
            left = if left.len() == n {
                a.next().unwrap_or_default()
            } else {
                &left[n..]
            };
            right = if right.len() == n {
                b.next().unwrap_or_default()
            } else {
                &right[n..]
            };
        }
        left.is_empty() && right.is_empty()
    }
}

impl Eq for StreamPayload {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_payload_counts_owned_vec_capacity_without_copying() {
        let mut bytes = Vec::with_capacity(4096);
        bytes.extend_from_slice(b"payload");
        let capacity = bytes.capacity();
        let pointer = bytes.as_ptr();
        let payload = StreamPayload::from(bytes);

        assert_eq!(payload.len(), 7);
        assert_eq!(payload.estimated_storage_bytes(), capacity);
        assert_eq!(payload.chunks().next().unwrap().as_ptr(), pointer);
        assert_eq!(
            StreamPayload::from(Vec::with_capacity(4096)).estimated_storage_bytes(),
            0
        );
    }
}
