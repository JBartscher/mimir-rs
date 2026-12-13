//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/executor.go.

use mimir_proto::statspb::{SafeStats, Stats};

use crate::planning::Node;
use crate::types::{
    Annotations, Error, InstantVectorSeriesData, OperatorEvaluationStats, QueryTimeRange,
    RangeVectorStepData, ScalarData, SeriesMetadata,
};

pub trait GroupEvaluator: Send + Sync {
    /// Creates a request to remotely evaluate an expression that produces a scalar.
    fn create_scalar_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error>;

    /// Creates a request to remotely evaluate an expression that produces an instant vector.
    fn create_instant_vector_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorRemoteExecutionResponse>, Error>;

    /// Creates a request to remotely evaluate an expression that produces a range vector.
    fn create_range_vector_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error>;

    /// The query statistics of the request being evaluated (Go `stats.FromContext(ctx)`).
    fn local_stats(&self) -> Option<SafeStats>;
}

pub trait RemoteExecutionResponse: Send {
    /// Triggers evaluation of the request. Must be called before any other method except
    /// `close`.
    fn start(&mut self) -> Result<(), Error>;

    /// Finishes evaluation of the request, discarding unread data. The last request of a group
    /// returns the group statistics from the remote evaluation, the others an empty set.
    fn finished_reading(&mut self) -> Result<Stats, Error>;

    /// Returns the evaluation stats and annotations for this request. Called once, after
    /// `finished_reading` was called for all requests in the group.
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error>;

    /// Cleans up any resources of this request (and of the group, for its last request). Safe
    /// to call more than once.
    fn close(&mut self);
}

pub trait ScalarRemoteExecutionResponse: RemoteExecutionResponse {
    fn get_values(&mut self) -> Result<ScalarData, Error>;
}

pub trait InstantVectorRemoteExecutionResponse: RemoteExecutionResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error>;
    fn get_next_series(&mut self) -> Result<InstantVectorSeriesData, Error>;
}

pub trait RangeVectorRemoteExecutionResponse: RemoteExecutionResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error>;

    /// Advances to the next series. `get_next_step_samples` may fail if this is called before
    /// the data of the current series was exhausted.
    fn advance_to_next_series(&mut self) -> Result<(), Error>;

    /// Returns the next step of the current series, or an error if the next data in the stream
    /// is for another series.
    fn get_next_step_samples(&mut self) -> Result<RangeVectorStepData, Error>;
}
