#![allow(dead_code, unused_variables)]

pub mod concepts;
pub mod connection;
pub mod db;
pub mod frame;
pub mod tests;

/// Convenience macro to construct an `Error::Other` variant from a format string
/// and optional arguments (backed by `anyhow::anyhow!`).
#[macro_export]
macro_rules! other {
    ($($args:tt)+) => {
        $crate::frame::Error::Other(anyhow::anyhow!($($args)+))
    };
}

/// Convenience macro to early-return an `Err(Error::Other(...))` from the current function,
/// accepting the same formatting arguments as `other!`.
#[macro_export]
macro_rules! bail_other {
    ($($args:tt)+) => {
        return Err($crate::other!($($args)+))
    };
}
