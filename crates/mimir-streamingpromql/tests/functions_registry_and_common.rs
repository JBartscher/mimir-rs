#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/functions/factories_test.go::TestRegisterFunction
// Upstream: pkg/streamingpromql/operators/functions/common_test.go::TestDropSeriesName
// Upstream: pkg/streamingpromql/operators/functions/common_test.go::TestFloatTransformationFunc
// Upstream: pkg/streamingpromql/operators/functions/common_test.go::TestFloatTransformationDropHistogramsFunc
// Upstream: pkg/streamingpromql/operators/functions/function_over_instant_vector_test.go::TestFunctionOverInstantVector
// Upstream: pkg/streamingpromql/operators/functions/function_over_instant_vector_test.go::TestFunctionOverInstantVectorWithScalarArgs
// Upstream: pkg/streamingpromql/operators/functions/min_of_max_of_test.go::TestMaxOf
// Upstream: pkg/streamingpromql/operators/functions/absent_test.go::TestAbsent_NextSeries_ExhaustedCondition

use std::sync::{Arc, Mutex};

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::functions::common::{
    drop_series_name, float_transformation_drop_histograms_func, float_transformation_func,
    FunctionOverInstantVectorDefinition,
};
use mimir_streamingpromql::operators::functions::{
    registered_functions, Function, FunctionOperator, FunctionOperatorFactory,
};
use mimir_streamingpromql::types::{
    Annotations, FPoint, InstantVectorOperator, InstantVectorSeriesData, QueryTimeRange,
    ScalarData, SeriesMetadata, SeriesOperator,
};
use mimir_tsdb::labels::Labels;

#[test]
fn test_register_function() {
    let acos = Function::from_promql_name("acos").unwrap();
    assert_eq!(acos, Function::Acos);
    let err = mimir_streamingpromql::operators::functions::register_function(
        Function::Acos,
        "acos",
        mimir_promql::ValueType::Vector,
        FunctionOperatorFactory::Raw(Arc::new(|_, _| unreachable!())),
    )
    .unwrap_err();
    assert!(err.to_string().contains("already been registered"));
    assert_eq!(
        registered_functions().get(&Function::Acos).unwrap().name,
        "acos"
    );
}

#[test]
fn test_drop_series_name() {
    use mimir_streamingpromql::types::pool::LabelsMemoryAccounting;
    let tracker = MemoryConsumptionTracker::unlimited();
    let metadata = vec![
        SeriesMetadata {
            labels: Labels::from_strings(&["__name__", "metric_name", "label1", "value1"]),
            drop_name: false,
        },
        SeriesMetadata {
            labels: Labels::from_strings(&["__name__", "another_metric", "label2", "value2"]),
            drop_name: false,
        },
    ];
    for m in &metadata {
        tracker
            .increase_memory_consumption_for_labels_compat(&m.labels)
            .unwrap();
    }
    let actual = drop_series_name(metadata, &tracker, false).unwrap();
    assert_eq!(
        actual,
        vec![
            SeriesMetadata {
                labels: Labels::from_strings(&["label1", "value1"]),
                drop_name: false,
            },
            SeriesMetadata {
                labels: Labels::from_strings(&["label2", "value2"]),
                drop_name: false,
            },
        ]
    );
}

#[test]
fn test_float_transformation_func() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let transform = float_transformation_func(|f| f * 2.0);
    let data = InstantVectorSeriesData {
        floats: vec![FPoint::new(0, 1.0), FPoint::new(0, 2.5)],
        histograms: Vec::new(),
    };
    let result = transform(data, &[], QueryTimeRange::new_instant(0), &tracker).unwrap();
    assert_eq!(result.floats[0].f, 2.0);
    assert_eq!(result.floats[1].f, 5.0);
    let _ = drop_series_name;
}

#[test]
fn test_float_transformation_drop_histograms_func() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let transform = float_transformation_drop_histograms_func(|f| f * 2.0);
    let result = transform(
        InstantVectorSeriesData {
            floats: vec![FPoint::new(0, 1.0), FPoint::new(0, 2.5)],
            histograms: Vec::new(),
        },
        &[],
        QueryTimeRange::new_instant(0),
        &tracker,
    )
    .unwrap();
    assert!(result.histograms.is_empty());
    assert_eq!(result.floats[0].f, 2.0);
    assert_eq!(result.floats[1].f, 5.0);
}

mod function_over_instant_vector_support {
    use super::*;
    use mimir_streamingpromql::types::{
        Error, InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
    };

    pub struct TestInstant {
        pub metadata: Vec<SeriesMetadata>,
        pub data: Vec<InstantVectorSeriesData>,
        pub index: usize,
    }

    impl Operator for TestInstant {
        fn expression_position(&self) -> PositionRange {
            PositionRange::default()
        }
        fn close(&mut self) {}
        fn prepare(
            &mut self,
            _: &PrepareParams,
            _: Arc<MemoryConsumptionTracker>,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn after_prepare(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finished_reading(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finalize(
            &mut self,
        ) -> Result<
            (
                mimir_streamingpromql::types::OperatorEvaluationStats,
                Annotations,
            ),
            Error,
        > {
            Ok((
                mimir_streamingpromql::types::OperatorEvaluationStats::new(
                    QueryTimeRange::new_instant(0),
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                ),
                Annotations::new(),
            ))
        }
    }
    impl SeriesOperator for TestInstant {
        fn series_metadata(
            &mut self,
            _: &[mimir_streamingpromql::types::Matcher],
            _: Arc<MemoryConsumptionTracker>,
        ) -> Result<Vec<SeriesMetadata>, Error> {
            Ok(self.metadata.clone())
        }
    }
    impl InstantVectorOperator for TestInstant {
        fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
            let data = self.data.get(self.index).cloned().unwrap_or_default();
            self.index += 1;
            Ok(data)
        }
    }

    pub struct Scalar {
        pub values: ScalarData,
    }
    impl Operator for Scalar {
        fn expression_position(&self) -> PositionRange {
            PositionRange::default()
        }
        fn close(&mut self) {}
        fn prepare(
            &mut self,
            _: &PrepareParams,
            _: Arc<MemoryConsumptionTracker>,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn after_prepare(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finished_reading(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finalize(
            &mut self,
        ) -> Result<
            (
                mimir_streamingpromql::types::OperatorEvaluationStats,
                Annotations,
            ),
            Error,
        > {
            Ok((
                mimir_streamingpromql::types::OperatorEvaluationStats::new(
                    QueryTimeRange::new_instant(0),
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                ),
                Annotations::new(),
            ))
        }
    }
    impl ScalarOperator for Scalar {
        fn get_values(&mut self) -> Result<ScalarData, Error> {
            let mut samples = mimir_streamingpromql::types::pool::get_fpoint_slice(
                self.values.samples.len(),
                &mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited(),
            )?;
            samples.extend_from_slice(&self.values.samples);
            Ok(ScalarData { samples })
        }
    }
}

#[test]
fn test_function_over_instant_vector() {
    use function_over_instant_vector_support::*;
    let inner = TestInstant {
        metadata: vec![SeriesMetadata {
            labels: Labels::from_strings(&["series", "0"]),
            drop_name: false,
        }],
        data: vec![InstantVectorSeriesData {
            floats: vec![FPoint::new(0, 1.0)],
            histograms: Vec::new(),
        }],
        index: 0,
    };
    let called = Arc::new(Mutex::new(0usize));
    let called2 = Arc::clone(&called);
    let def = FunctionOverInstantVectorDefinition {
        series_data_func: Arc::new(move |data, _, _, _| {
            *called2.lock().unwrap() += 1;
            Ok(data)
        }),
        series_metadata_function: Default::default(),
    };
    let mut op = mimir_streamingpromql::operators::functions::FunctionOverInstantVector::new(
        Box::new(inner),
        Vec::new(),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        def,
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );
    assert_eq!(
        op.series_metadata(&[], Arc::new(MemoryConsumptionTracker::unlimited()))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(op.next_series().unwrap().floats[0].f, 1.0);
    assert_eq!(*called.lock().unwrap(), 1);
}

#[test]
fn test_function_over_instant_vector_with_scalar_args() {
    use function_over_instant_vector_support::*;
    let inner = TestInstant {
        metadata: Vec::new(),
        data: vec![InstantVectorSeriesData {
            floats: vec![FPoint::new(0, 1.0)],
            histograms: Vec::new(),
        }],
        index: 0,
    };
    let scalar = Scalar {
        values: ScalarData {
            samples: vec![FPoint::new(0, 3.0)],
        },
    };
    let def = FunctionOverInstantVectorDefinition {
        series_data_func: Arc::new(|data, scalars, _, _| {
            assert_eq!(scalars[0].samples[0].f, 3.0);
            Ok(data)
        }),
        series_metadata_function: Default::default(),
    };
    let mut op = mimir_streamingpromql::operators::functions::FunctionOverInstantVector::new(
        Box::new(inner),
        vec![Box::new(scalar)],
        Arc::new(MemoryConsumptionTracker::unlimited()),
        def,
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );
    let _ = op
        .series_metadata(&[], Arc::new(MemoryConsumptionTracker::unlimited()))
        .unwrap();
    assert_eq!(op.next_series().unwrap().floats[0].f, 1.0);
}

#[test]
fn test_max_of() {
    use function_over_instant_vector_support::Scalar;
    use mimir_streamingpromql::operators::functions::min_of_max_of::new_max_of;
    use mimir_streamingpromql::types::ScalarOperator;
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut a_samples = mimir_streamingpromql::types::pool::get_fpoint_slice(1, &tracker).unwrap();
    a_samples.push(FPoint::new(0, f64::NAN));
    let mut b_samples = mimir_streamingpromql::types::pool::get_fpoint_slice(1, &tracker).unwrap();
    b_samples.push(FPoint::new(0, 3.0));
    let a = Scalar {
        values: ScalarData { samples: a_samples },
    };
    let b = Scalar {
        values: ScalarData { samples: b_samples },
    };
    let mut op = new_max_of(
        Box::new(a),
        Box::new(b),
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );
    let mut values = op.get_values().unwrap();
    assert_eq!(values.samples, vec![FPoint::new(0, 3.0)]);
    mimir_streamingpromql::types::pool::put_fpoint_slice(&mut values.samples, &tracker);
}

#[test]
fn test_absent_next_series_exhausted_condition() {
    use function_over_instant_vector_support::TestInstant;
    use mimir_streamingpromql::operators::functions::absent::Absent;
    use mimir_streamingpromql::types::InstantVectorOperator;
    let inner = TestInstant {
        metadata: Vec::new(),
        data: Vec::new(),
        index: 0,
    };
    let mut absent = Absent::new(
        Box::new(inner),
        Labels::empty(),
        QueryTimeRange::new_instant(0),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        PositionRange::default(),
    );
    let first = absent.next_series().unwrap();
    assert_eq!(first.floats, vec![FPoint::new(0, 1.0)]);
    assert!(absent.next_series().is_err());
    let _ = FunctionOperator::Instant(Box::new(TestInstant {
        metadata: Vec::new(),
        data: Vec::new(),
        index: 0,
    }));
}
