#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::requestoptions::{
    context_with_options, decode_cache_disabled_option, encode_options, options_from_context,
    HeaderMap, OptionDecoder, Options, RequestContext, CACHE_CONTROL_HEADER, NO_STORE_VALUE,
    TOTAL_SHARDS_CONTROL_HEADER,
};

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestDecodeOptions
fn test_decode_options() {
    let decoder = OptionDecoder::default();
    assert_eq!(
        Options::default(),
        decoder.decode_options(&HeaderMap::new()).unwrap()
    );

    let mut headers = HeaderMap::new();
    headers.insert("X-Test-Header", "true");
    let decoder = OptionDecoder::new(vec!["X-Test-Header".to_string()]);
    let opts = decoder.decode_options(&headers).unwrap();
    assert_eq!(Some("true"), opts.propagated_headers.get("X-Test-Header"));

    let decoder = OptionDecoder::default();
    let opts = decoder.decode_options(&headers).unwrap();
    assert!(opts.propagated_headers.is_empty());

    let mut headers = HeaderMap::new();
    headers.insert(CACHE_CONTROL_HEADER, NO_STORE_VALUE);
    assert!(decoder.decode_options(&headers).unwrap().cache_disabled);

    let mut headers = HeaderMap::new();
    headers.insert(TOTAL_SHARDS_CONTROL_HEADER, "64");
    let opts = decoder.decode_options(&headers).unwrap();
    assert_eq!(64, opts.total_shards);
    assert!(!opts.sharding_disabled);

    let mut headers = HeaderMap::new();
    headers.insert(TOTAL_SHARDS_CONTROL_HEADER, "0");
    let opts = decoder.decode_options(&headers).unwrap();
    assert!(opts.sharding_disabled);
    assert_eq!(0, opts.total_shards);

    let mut headers = HeaderMap::new();
    headers.append(TOTAL_SHARDS_CONTROL_HEADER, "16");
    headers.append(TOTAL_SHARDS_CONTROL_HEADER, "32");
    assert_eq!(32, decoder.decode_options(&headers).unwrap().total_shards);

    let mut headers = HeaderMap::new();
    headers.insert(TOTAL_SHARDS_CONTROL_HEADER, "not-a-number");
    let err = decoder.decode_options(&headers).unwrap_err();
    assert!(err.starts_with("invalid Sharding-Control header:"));

    let mut headers = HeaderMap::new();
    headers.append(TOTAL_SHARDS_CONTROL_HEADER, "16");
    headers.append(TOTAL_SHARDS_CONTROL_HEADER, "not-a-number");
    assert!(decoder.decode_options(&headers).is_err());

    let mut headers = HeaderMap::new();
    headers.insert(TOTAL_SHARDS_CONTROL_HEADER, "4294967296");
    assert!(decoder.decode_options(&headers).is_err());
}

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestEncodeDecodeOptionsRoundTrip
fn test_encode_decode_options_round_trip() {
    for options in [
        Options::default(),
        Options {
            cache_disabled: true,
            ..Options::default()
        },
        Options {
            sharding_disabled: true,
            ..Options::default()
        },
        Options {
            total_shards: 128,
            ..Options::default()
        },
        Options {
            cache_disabled: true,
            total_shards: 32,
            ..Options::default()
        },
    ] {
        let mut headers = HeaderMap::new();
        encode_options(&mut headers, &options);
        assert_eq!(
            options,
            OptionDecoder::default().decode_options(&headers).unwrap()
        );
    }
}

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestEncodeOptionsDoesNotSerializePropagatedHeaders
fn test_encode_options_does_not_serialize_propagated_headers() {
    let mut propagated = HeaderMap::new();
    propagated.insert("X-Test-Header", "true");
    let mut headers = HeaderMap::new();
    encode_options(
        &mut headers,
        &Options {
            propagated_headers: propagated,
            ..Options::default()
        },
    );
    assert!(headers.values("X-Test-Header").is_empty());
}

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestDecodeCacheDisabledOption
fn test_decode_cache_disabled_option() {
    let mut headers = HeaderMap::new();
    assert!(!decode_cache_disabled_option(&headers));
    headers.insert(CACHE_CONTROL_HEADER, NO_STORE_VALUE);
    assert!(decode_cache_disabled_option(&headers));

    let mut headers = HeaderMap::new();
    headers.insert(CACHE_CONTROL_HEADER, "max-age=0");
    assert!(!decode_cache_disabled_option(&headers));

    let mut headers = HeaderMap::new();
    headers.append(CACHE_CONTROL_HEADER, "max-age=0");
    headers.append(CACHE_CONTROL_HEADER, NO_STORE_VALUE);
    assert!(decode_cache_disabled_option(&headers));
}

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestContextRoundTrip
fn test_context_round_trip() {
    let input = Options {
        cache_disabled: true,
        sharding_disabled: true,
        total_shards: 16,
        propagated_headers: HeaderMap::new(),
    };
    let ctx = context_with_options(&RequestContext::background(), input.clone());
    assert_eq!(input, options_from_context(&ctx));
}

#[test]
// Upstream: pkg/streamingpromql/requestoptions/options_test.go::TestOptionsFromContextZeroValueWhenAbsent
fn test_options_from_context_zero_value_when_absent() {
    assert_eq!(
        Options::default(),
        options_from_context(&RequestContext::background())
    );
}
