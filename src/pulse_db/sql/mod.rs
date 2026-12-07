//! SQL statement dispatch (see `docs/ARCHITECTURE.md` §10).

pub mod batch;
pub mod deploy;
pub mod executor;
pub mod expr;
pub mod insert;
pub mod live_tail;
pub mod parser;
pub mod planner;
pub mod projection;
pub mod read_files;
pub mod streaming;
pub mod table_follower;
pub mod table_source;

pub use batch::{
    BatchArgError, BatchArgs, BatchSources, ChannelSource, SubscriberSource, Window, WindowSource,
    Windower,
};
pub use deploy::{DeployError, DeploymentDropHook, NoDependents};
pub use executor::{SqlEngine, SqlError, SqlOutput};
pub use expr::{evaluate, EvalContext, ExprError};
pub use insert::{values_batch, InsertError, InsertMapping, DEFAULT_INSERT_TIMEOUT};
pub use live_tail::{DeploymentSource, DeploymentSources, LiveTailError};
pub use planner::{
    plan_select, BatchSource, PlanError, Scan, SelectPipeline, SourceRef, SourceRegistry,
    SourceResolver,
};
pub use projection::{filter_batch, filter_mask, Projection};
pub use read_files::{FileFormat, FilesSource, ReadFiles, ReadFilesError, READ_FILES};
pub use streaming::{QueryState, StreamingQueries};
pub use table_follower::{TableFollower, TableFollowers};
pub use table_source::{TableSource, TableSources};

#[cfg(test)]
mod test_batch;
#[cfg(test)]
mod test_deploy;
#[cfg(test)]
mod test_executor;
#[cfg(test)]
mod test_expr;
#[cfg(test)]
mod test_insert;
#[cfg(test)]
mod test_live_tail;
#[cfg(test)]
mod test_parser;
#[cfg(test)]
mod test_planner;
#[cfg(test)]
mod test_projection;
#[cfg(test)]
mod test_read_files;
#[cfg(test)]
mod test_table_follower;
#[cfg(test)]
mod test_table_source;
