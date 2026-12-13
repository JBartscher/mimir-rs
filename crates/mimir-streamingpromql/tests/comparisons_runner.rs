include!("comparisons_runner_support/mod.rs");

fn histograms_match(
    expected: &FloatHistogram,
    actual: &FloatHistogram,
    counter_reset_hint_set: bool,
) -> bool {
    let mut expected = expected.clone();
    let mut actual = actual.clone();
    expected.compact(0);
    actual.compact(0);
    if expected.schema != actual.schema
        || !almost_equal(expected.count, actual.count)
        || !almost_equal(expected.sum, actual.sum)
        || expected.zero_threshold != actual.zero_threshold
        || !almost_equal(expected.zero_count, actual.zero_count)
        || (counter_reset_hint_set && expected.counter_reset_hint != actual.counter_reset_hint)
    {
        return false;
    }
    if expected.custom_values != actual.custom_values {
        return false;
    }
    if expected.positive_spans != actual.positive_spans
        || expected.negative_spans != actual.negative_spans
        || !float_slices_match(&expected.positive_buckets, &actual.positive_buckets)
        || !float_slices_match(&expected.negative_buckets, &actual.negative_buckets)
    {
        return false;
    }
    assert_histograms_match(&expected, &actual);
    true
}

fn float_slices_match(expected: &[f64], actual: &[f64]) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|(expected, actual)| almost_equal(*expected, *actual))
}

fn append_load_block(storage: &mut MemoryStorage, block: &LoadBlock) -> Result<(), String> {
    let mut new_series = Vec::new();
    for line in &block.lines {
        let (labels, values) = parse_series_values(line)?;
        let mut samples = Vec::new();
        for (index, value) in values.into_iter().enumerate() {
            let t = index as i64 * block.interval_ms;
            match value {
                ExpectedValue::Omitted => {}
                ExpectedValue::Float(f) => samples.push(StorageSample::Float(FPoint::new(t, f))),
                ExpectedValue::Histogram(h) => samples.push(StorageSample::Histogram(HPoint::new(
                    t,
                    Some(Arc::clone(&h.histogram)),
                ))),
            }
        }
        new_series.push(Arc::new(MemorySeries::new(labels, samples))
            as Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>);
    }
    if block.with_nhcb {
        append_nhcb_series(&mut new_series)?;
    }

    for series in new_series {
        if let Some(existing) = storage
            .series
            .iter_mut()
            .find(|existing| existing.labels() == series.labels())
        {
            let mut merged = existing.samples().to_vec();
            merged.extend_from_slice(series.samples());
            merged.sort_by_key(|sample| sample.timestamp());
            let mut deduped: Vec<StorageSample> = Vec::with_capacity(merged.len());
            for sample in merged {
                if let Some(last) = deduped.last_mut() {
                    if last.timestamp() == sample.timestamp() {
                        *last = sample;
                        continue;
                    }
                }
                deduped.push(sample);
            }
            *existing = Arc::new(MemorySeries::new(series.labels().clone(), deduped))
                as Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>;
        } else {
            storage.series.push(series);
        }
    }
    Ok(())
}

fn append_nhcb_series(
    series: &mut Vec<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>>,
) -> Result<(), String> {
    #[derive(Clone)]
    struct TempBucket {
        le: f64,
        count: f64,
    }
    #[derive(Clone, Default)]
    struct TempHistogram {
        buckets: Vec<TempBucket>,
        count: f64,
        sum: f64,
        has_count: bool,
    }
    impl TempHistogram {
        fn set_bucket(&mut self, le: f64, count: f64) {
            if let Some(existing) = self.buckets.iter_mut().find(|bucket| bucket.le == le) {
                existing.count = count;
                return;
            }
            let index = self
                .buckets
                .iter()
                .position(|bucket| bucket.le > le)
                .unwrap_or(self.buckets.len());
            self.buckets.insert(index, TempBucket { le, count });
        }
    }

    let mut histograms: BTreeMap<String, (Labels, BTreeMap<i64, TempHistogram>)> = BTreeMap::new();
    for series in series.iter() {
        let labels = series.labels();
        let name = labels.get("__name__");
        let (suffix, base) = split_classic_histogram_name(name);
        if suffix == ClassicSuffix::None {
            continue;
        }
        for sample in series.samples() {
            let StorageSample::Float(point) = sample else {
                continue;
            };
            let key = format!("{base}{{{}}}", format_labels_without_name_and_le(labels));
            let entry = histograms.entry(key).or_insert_with(|| {
                let mut builder = LabelsBuilder::new(labels.clone());
                builder.set("__name__", &base);
                builder.del(&["le"]);
                (builder.labels(), BTreeMap::new())
            });
            let histogram = entry.1.entry(point.t).or_default();
            match suffix {
                ClassicSuffix::Bucket => {
                    let le = labels.get("le");
                    if let Ok(le) = le.parse::<f64>() {
                        if !le.is_nan() {
                            histogram.set_bucket(le, point.f);
                        }
                    }
                }
                ClassicSuffix::Count => {
                    histogram.count = point.f;
                    histogram.has_count = true;
                }
                ClassicSuffix::Sum => histogram.sum = point.f,
                ClassicSuffix::None => {}
            }
        }
    }

    for (_, (labels, samples_by_timestamp)) in histograms {
        let mut samples = Vec::new();
        for (t, mut histogram) in samples_by_timestamp {
            if !histogram.has_count {
                if let Some(last) = histogram.buckets.last() {
                    histogram.count = last.count;
                } else {
                    continue;
                }
            }
            if histogram
                .buckets
                .last()
                .is_none_or(|bucket| bucket.le != f64::INFINITY)
            {
                histogram.buckets.push(TempBucket {
                    le: f64::INFINITY,
                    count: histogram.count,
                });
            }
            let mut custom_values = Vec::new();
            let mut counts = Vec::new();
            let mut previous = 0.0;
            for bucket in &histogram.buckets {
                counts.push(bucket.count - previous);
                previous = bucket.count;
                if bucket.le != f64::INFINITY {
                    custom_values.push(bucket.le);
                }
            }
            if previous != histogram.count {
                return Err("NHCB conversion count mismatch".to_string());
            }
            let mut float_histogram = FloatHistogram {
                counter_reset_hint: CounterResetHint::UnknownCounterReset,
                schema: -53,
                count: histogram.count,
                sum: histogram.sum,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: counts.len() as u32,
                }],
                positive_buckets: counts,
                custom_values,
                ..FloatHistogram::default()
            };
            float_histogram.compact(0);
            float_histogram
                .validate()
                .map_err(|err| format!("invalid NHCB histogram: {err}"))?;
            samples.push(StorageSample::Histogram(HPoint::new(
                t,
                Some(Arc::new(float_histogram)),
            )));
        }
        if !samples.is_empty() {
            series.push(Arc::new(MemorySeries::new(labels, samples))
                as Arc<
                    dyn mimir_streamingpromql::operators::selectors::StorageSeries,
                >);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClassicSuffix {
    None,
    Bucket,
    Count,
    Sum,
}

fn split_classic_histogram_name(name: &str) -> (ClassicSuffix, String) {
    if let Some(base) = name.strip_suffix("_bucket") {
        (ClassicSuffix::Bucket, base.to_string())
    } else if let Some(base) = name.strip_suffix("_sum") {
        (ClassicSuffix::Sum, base.to_string())
    } else if let Some(base) = name.strip_suffix("_count") {
        (ClassicSuffix::Count, base.to_string())
    } else {
        (ClassicSuffix::None, name.to_string())
    }
}

fn format_labels_without_name_and_le(labels: &Labels) -> String {
    labels
        .iter()
        .filter(|(name, _)| *name != "__name__" && *name != "le")
        .map(|(name, value)| format!("{name}=\"{value}\""))
        .collect::<Vec<_>>()
        .join(",")
}

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestUpstreamTestCases
#[test]
fn test_upstream_test_cases() {
    run_upstream_test_cases();
}

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestOurTestCases
#[test]
fn test_our_test_cases() {
    run_our_test_cases();
}
