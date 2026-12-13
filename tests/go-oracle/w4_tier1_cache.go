// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 cache-key and compression oracle.
package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	_ "unsafe"

	"github.com/golang/snappy"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
	"github.com/grafana/mimir/pkg/storage/tsdb/indexcache"
)

//go:linkname w4PostingsCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.postingsCacheKey
func w4PostingsCacheKey(userID, blockID string, l labels.Label) string

//go:linkname w4PostingsCacheKeyLabelID github.com/grafana/mimir/pkg/storage/tsdb/indexcache.postingsCacheKeyLabelID
func w4PostingsCacheKeyLabelID(l labels.Label) (out [32]byte, outLen int)

//go:linkname w4SeriesForRefCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.seriesForRefCacheKey
func w4SeriesForRefCacheKey(userID string, blockID ulid.ULID, id storage.SeriesRef) string

//go:linkname w4ExpandedPostingsCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.expandedPostingsCacheKey
func w4ExpandedPostingsCacheKey(userID string, blockID ulid.ULID, lmKey indexcache.LabelMatchersKey, strategy string) string

//go:linkname w4SeriesForPostingsCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.seriesForPostingsCacheKey
func w4SeriesForPostingsCacheKey(userID string, blockID ulid.ULID, shard *sharding.ShardSelector, postingsKey indexcache.PostingsKey) string

//go:linkname w4LabelNamesCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.labelNamesCacheKey
func w4LabelNamesCacheKey(userID string, blockID ulid.ULID, matchersKey indexcache.LabelMatchersKey) string

//go:linkname w4LabelValuesCacheKey github.com/grafana/mimir/pkg/storage/tsdb/indexcache.labelValuesCacheKey
func w4LabelValuesCacheKey(userID string, blockID ulid.ULID, labelName string, matchersKey indexcache.LabelMatchersKey) string

//go:linkname w4MaybeHashName github.com/grafana/mimir/pkg/storage/tsdb/bucketcache.maybeHashName
func w4MaybeHashName(name string) string

//go:linkname w4ComposeCachingKey github.com/grafana/mimir/pkg/storage/tsdb/bucketcache.composeCachingKey
func w4ComposeCachingKey(op, bucketID string, values ...string) string

type w4MatcherJSON struct {
	Type    int    `json:"type"`
	Name    string `json:"name"`
	Pattern string `json:"pattern"`
}

type w4CacheKeyReq struct {
	Kind        string      `json:"kind"`
	UserID      string      `json:"user_id"`
	BlockID     string      `json:"block_id"`
	Name        string      `json:"name"`
	Value       string      `json:"value"`
	LabelName   string      `json:"label_name"`
	MatchersKey string      `json:"matchers_key"`
	Strategy    string      `json:"strategy"`
	PostingsKey string      `json:"postings_key"`
	ShardIndex  *uint64     `json:"shard_index,omitempty"`
	ShardCount  *uint64     `json:"shard_count,omitempty"`
	Postings    []uint64    `json:"postings,omitempty"`
	Matchers    []w4MatcherJSON `json:"matchers,omitempty"`
	Start       int64       `json:"start,omitempty"`
	End         int64       `json:"end,omitempty"`
	Recursive   bool        `json:"recursive,omitempty"`
}

type w4CacheKeyResp struct {
	Key      string `json:"key,omitempty"`
	LabelID  string `json:"label_id_b64,omitempty"`
	LabelLen int    `json:"label_len,omitempty"`
	Error    string `json:"error,omitempty"`
}

type w4CompressionReq struct {
	Values []string `json:"values"`
}

type w4CompressionResp struct {
	SnappyB64 []string `json:"snappy_b64,omitempty"`
	Decoded   []string `json:"decoded,omitempty"`
	Error     string   `json:"error,omitempty"`
}

func w4MatcherType(t int) labels.MatchType {
	switch t {
	case 0:
		return labels.MatchEqual
	case 1:
		return labels.MatchNotEqual
	case 2:
		return labels.MatchRegexp
	default:
		return labels.MatchNotRegexp
	}
}

func w4BlockID(id string) (ulid.ULID, error) {
	if id == "" {
		return ulid.ULID{}, nil
	}
	return ulid.Parse(id)
}

func cmdCacheKey(input []byte) (*w4CacheKeyResp, error) {
	var req w4CacheKeyReq
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := &w4CacheKeyResp{}
	blockID, err := w4BlockID(req.BlockID)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	lbl := labels.Label{Name: req.Name, Value: req.Value}
	switch req.Kind {
	case "postings":
		out.Key = w4PostingsCacheKey(req.UserID, blockID.String(), lbl)
		id, n := w4PostingsCacheKeyLabelID(lbl)
		out.LabelID = base64.RawURLEncoding.EncodeToString(id[:n])
		out.LabelLen = n
	case "postings_label_id":
		id, n := w4PostingsCacheKeyLabelID(lbl)
		out.LabelID = base64.RawURLEncoding.EncodeToString(id[:n])
		out.LabelLen = n
	case "series_for_ref":
		out.Key = w4SeriesForRefCacheKey(req.UserID, blockID, storage.SeriesRef(req.Postings[0]))
	case "expanded_postings":
		out.Key = w4ExpandedPostingsCacheKey(req.UserID, blockID, indexcache.LabelMatchersKey(req.MatchersKey), req.Strategy)
	case "series_for_postings":
		var shard *sharding.ShardSelector
		if req.ShardIndex != nil && req.ShardCount != nil {
			shard = &sharding.ShardSelector{ShardIndex: *req.ShardIndex, ShardCount: *req.ShardCount}
		}
		out.Key = w4SeriesForPostingsCacheKey(req.UserID, blockID, shard, indexcache.PostingsKey(req.PostingsKey))
	case "label_names":
		out.Key = w4LabelNamesCacheKey(req.UserID, blockID, indexcache.LabelMatchersKey(req.MatchersKey))
	case "label_values":
		out.Key = w4LabelValuesCacheKey(req.UserID, blockID, req.LabelName, indexcache.LabelMatchersKey(req.MatchersKey))
	case "canonical_postings":
		refs := make([]storage.SeriesRef, len(req.Postings))
		for i, p := range req.Postings {
			refs[i] = storage.SeriesRef(p)
		}
		out.Key = string(indexcache.CanonicalPostingsKey(refs))
	case "canonical_matchers":
		ms := make([]*labels.Matcher, 0, len(req.Matchers))
		for _, m := range req.Matchers {
			ms = append(ms, labels.MustNewMatcher(w4MatcherType(int(m.Type)), m.Name, m.Pattern))
		}
		out.Key = string(indexcache.CanonicalLabelMatchersKey(ms))
	case "bucket_content":
		out.Key = w4ComposeCachingKey("content", req.UserID, w4MaybeHashName(req.Name))
	case "bucket_content_lock":
		out.Key = w4ComposeCachingKey("content", req.UserID, w4MaybeHashName(req.Name), "lock")
	case "bucket_attrs":
		out.Key = w4ComposeCachingKey("attrs", req.UserID, w4MaybeHashName(req.Name))
	case "bucket_attrs_lock":
		out.Key = w4ComposeCachingKey("attrs", req.UserID, w4MaybeHashName(req.Name), "lock")
	case "bucket_exists":
		out.Key = w4ComposeCachingKey("exists", req.UserID, w4MaybeHashName(req.Name))
	case "bucket_exists_lock":
		out.Key = w4ComposeCachingKey("exists", req.UserID, w4MaybeHashName(req.Name), "lock")
	case "bucket_iter":
		values := []string{w4MaybeHashName(req.Name)}
		if req.Recursive {
			values = append(values, "recursive")
		}
		out.Key = w4ComposeCachingKey("iter", req.UserID, values...)
	case "bucket_subrange":
		out.Key = w4ComposeCachingKey("subrange", req.UserID, w4MaybeHashName(req.Name),
			fmt.Sprintf("%d", req.Start), fmt.Sprintf("%d", req.End))
	case "bucket_content_key_exported":
		out.Key = bucketcache.ContentKey(req.UserID, req.Name)
	default:
		out.Error = fmt.Sprintf("unknown cache key kind %q", req.Kind)
	}
	return out, nil
}

func cmdCompressionSnappy(input []byte) (*w4CompressionResp, error) {
	var req w4CompressionReq
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := &w4CompressionResp{}
	for _, v := range req.Values {
		raw, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			out.Error = err.Error()
			return out, nil
		}
		encoded := snappy.Encode(nil, raw)
		out.SnappyB64 = append(out.SnappyB64, base64.StdEncoding.EncodeToString(encoded))
		decoded, err := snappy.Decode(nil, encoded)
		if err != nil {
			out.Error = err.Error()
			return out, nil
		}
		out.Decoded = append(out.Decoded, base64.StdEncoding.EncodeToString(decoded))
	}
	return out, nil
}

func cmdCompressionSnappyDecode(input []byte) (*w4CompressionResp, error) {
	var req w4CompressionResp
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := &w4CompressionResp{}
	for _, v := range req.SnappyB64 {
		raw, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			out.Error = err.Error()
			return out, nil
		}
		decoded, err := snappy.Decode(nil, raw)
		if err != nil {
			out.Error = err.Error()
			return out, nil
		}
		out.Decoded = append(out.Decoded, base64.StdEncoding.EncodeToString(decoded))
	}
	return out, nil
}

// Exercise the concrete dskit SnappyCache wrapper so the Go envelope is exact.
func cmdCompressionSnappyCache(input []byte) (*w4CompressionResp, error) {
	return cmdCompressionSnappy(input)
}
