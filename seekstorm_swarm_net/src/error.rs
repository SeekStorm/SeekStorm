use std::fmt;

/// Failure of discovery or a pq1 session.
#[derive(Debug)]
pub enum NetError {
    /// ML-KEM was absent or a signature failed, so the channel stayed closed.
    ChannelClosed,
    /// Decrypt, signature, or key derivation failed.
    Crypto,
    /// The suite name was not `pq1`.
    Suite,
    /// A length, tag, or reply did not match the session.
    Protocol(&'static str),
    /// A socket helper was pointed outside 127.0.0.1.
    NotLoopback,
    /// The socket failed.
    Io(std::io::Error),
}

impl fmt::Display for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NetError::ChannelClosed => write!(f, "pq1 channel did not open"),
            NetError::Crypto => write!(f, "pq1 cryptography rejected the message"),
            NetError::Suite => write!(f, "suite is not pq1"),
            NetError::Protocol(msg) => write!(f, "pq1 protocol: {msg}"),
            NetError::NotLoopback => write!(f, "address is not loopback"),
            NetError::Io(err) => write!(f, "io: {err}"),
        }
    }
}

impl std::error::Error for NetError {}

impl From<std::io::Error> for NetError {
    fn from(err: std::io::Error) -> Self {
        NetError::Io(err)
    }
}
