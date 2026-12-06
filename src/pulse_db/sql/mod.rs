//! SQL statement dispatch (see `docs/ARCHITECTURE.md` §10).

pub mod deploy;
pub mod executor;
pub mod parser;

pub use deploy::{DeployError, DeploymentDropHook, NoDependents};
pub use executor::{SqlEngine, SqlError, SqlOutput};

#[cfg(test)]
mod test_deploy;
#[cfg(test)]
mod test_executor;
#[cfg(test)]
mod test_parser;
