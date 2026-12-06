//! SQL statement dispatch (see `docs/ARCHITECTURE.md` §10).

pub mod executor;
pub mod parser;

pub use executor::{SqlEngine, SqlError, SqlOutput};

#[cfg(test)]
mod test_executor;
#[cfg(test)]
mod test_parser;
