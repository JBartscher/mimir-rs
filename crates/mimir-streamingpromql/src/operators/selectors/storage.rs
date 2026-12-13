//! Storage abstraction used by selectors.
//!
//! The Go implementation depends on Prometheus' storage.SeriesSet. The Rust
//! TSDB has no equivalent trait, so selectors consume this small abstraction
//! instead. Implementations may be backed by a TSDB or by in-memory test data.

use std::sync::Arc;

use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use crate::types::{Error, FPoint, HPoint};

#[derive(Clone, Debug)]
pub enum StorageSample {
    Float(FPoint),
    Histogram(HPoint),
}

impl StorageSample {
    pub fn timestamp(&self) -> i64 {
        match self {
            Self::Float(point) => point.t,
            Self::Histogram(point) => point.t,
        }
    }
}

pub trait StorageSeriesIterator: Send {
    fn next(&mut self) -> super::iterator::ValueType;
    fn seek(&mut self, timestamp: i64) -> super::iterator::ValueType;
    fn at_t(&self) -> i64;
    fn at_st(&self) -> i64 {
        self.at_t()
    }
    fn at(&self) -> (i64, f64);
    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>);
    fn current_type(&self) -> super::iterator::ValueType;
    fn err(&self) -> Option<Error> {
        None
    }
}

pub trait StorageSeries: Send + Sync {
    fn labels(&self) -> &Labels;
    fn samples(&self) -> &[StorageSample];
    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        None
    }
}

pub trait StorageSeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&self) -> Option<std::sync::Arc<dyn StorageSeries>>;
    fn err(&self) -> Option<Error> {
        None
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectHints {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub range: i64,
}

pub trait StorageQuerier: Send {
    fn select(
        &mut self,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, Error>;
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

pub trait Storage: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn StorageQuerier>, Error>;
}
