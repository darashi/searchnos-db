#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Ord, PartialOrd)]
pub struct Kind(u32);

impl Kind {
    pub fn from_u16(value: u16) -> Self {
        Self(value as u32)
    }

    pub fn from_u32(value: u32) -> Self {
        Self(value)
    }

    #[cfg(test)]
    pub fn as_u16(self) -> u16 {
        self.0 as u16
    }

    pub fn as_u32(self) -> u32 {
        self.0
    }
}

impl From<u16> for Kind {
    fn from(value: u16) -> Self {
        Self::from_u16(value)
    }
}

impl From<u32> for Kind {
    fn from(value: u32) -> Self {
        Self::from_u32(value)
    }
}
