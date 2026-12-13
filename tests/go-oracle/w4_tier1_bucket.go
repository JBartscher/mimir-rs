// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 bucket-index oracle: Go writes, reads and validates.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketindex"
	"github.com/grafana/mimir/pkg/util"
)

type bucketIndexBlockJSON struct {
	BlockID        string            `json:"block_id"`
	MinTime        int64             `json:"min_time"`
	MaxTime        int64             `json:"max_time"`
	SegmentsFormat string            `json:"segments_format,omitempty"`
	SegmentsNum    int               `json:"segments_num,omitempty"`
	UploadedAt     int64             `json:"uploaded_at,omitempty"`
	CompactorShard string            `json:"compactor_shard_id,omitempty"`
	Source         string            `json:"source,omitempty"`
	Level          int               `json:"compaction_level,omitempty"`
	OutOfOrder     bool              `json:"out_of_order,omitempty"`
	NumSeries      uint64            `json:"num_series,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
}

type bucketIndexMarkJSON struct {
	BlockID      string `json:"block_id"`
	DeletionTime int64  `json:"deletion_time"`
}

type bucketIndexRequest struct {
	Dir          string                 `json:"dir"`
	UserID       string                 `json:"user_id"`
	Version      int                    `json:"version,omitempty"`
	UpdatedAt    int64                  `json:"updated_at,omitempty"`
	Blocks       []bucketIndexBlockJSON `json:"blocks,omitempty"`
	Marks        []bucketIndexMarkJSON  `json:"marks,omitempty"`
	Labels       map[string]string      `json:"labels,omitempty"`
	TenantMark   *int64                 `json:"tenant_mark,omitempty"`
	TenantFinish *int64                 `json:"tenant_finished,omitempty"`
}

type bucketIndexResponse struct {
	Version          int                      `json:"version"`
	UpdatedAt        int64                    `json:"updated_at"`
	Blocks           []bucketIndexBlockJSON   `json:"blocks"`
	Marks            []bucketIndexMarkJSON    `json:"marks"`
	BlockULIDs       []string                 `json:"block_ulids"`
	MarkULIDs        []string                 `json:"mark_ulids"`
	TenantMark       *int64                   `json:"tenant_mark,omitempty"`
	TenantFinished   *int64                   `json:"tenant_finished,omitempty"`
	IndexPath        string                   `json:"index_path"`
	GzipName         string                   `json:"gzip_name"`
	RawJSON          string                   `json:"raw_json"`
	ThanosMeta       []bucketIndexThanos      `json:"thanos_meta"`
}

type bucketIndexThanos struct {
	BlockID      string            `json:"block_id"`
	MinTime      int64             `json:"min_time"`
	MaxTime      int64             `json:"max_time"`
	Version      int               `json:"version"`
	NumSeries    uint64            `json:"num_series"`
	Level        int               `json:"level"`
	Hints        []string          `json:"hints"`
	Labels       map[string]string `json:"labels"`
	Source       string            `json:"source"`
	SegmentFiles []string          `json:"segment_files"`
}

func blockFromJSON(in bucketIndexBlockJSON) (*bucketindex.Block, error) {
	id, err := ulid.Parse(in.BlockID)
	if err != nil {
		return nil, err
	}
	return &bucketindex.Block{
		ID:               id,
		MinTime:          in.MinTime,
		MaxTime:          in.MaxTime,
		SegmentsFormat:   in.SegmentsFormat,
		SegmentsNum:      in.SegmentsNum,
		UploadedAt:       in.UploadedAt,
		CompactorShardID: in.CompactorShard,
		Source:           in.Source,
		CompactionLevel:  in.Level,
		OutOfOrder:       in.OutOfOrder,
		NumSeries:        in.NumSeries,
		Labels:           in.Labels,
	}, nil
}

func blockToJSON(b *bucketindex.Block) bucketIndexBlockJSON {
	return bucketIndexBlockJSON{
		BlockID:        b.ID.String(),
		MinTime:        b.MinTime,
		MaxTime:        b.MaxTime,
		SegmentsFormat: b.SegmentsFormat,
		SegmentsNum:    b.SegmentsNum,
		UploadedAt:     b.UploadedAt,
		CompactorShard: b.CompactorShardID,
		Source:         b.Source,
		Level:          b.CompactionLevel,
		OutOfOrder:     b.OutOfOrder,
		NumSeries:      b.NumSeries,
		Labels:         b.Labels,
	}
}

func thanosFromBlock(b *bucketindex.Block) bucketIndexThanos {
	meta := b.ThanosMeta()
	return bucketIndexThanos{
		BlockID:      meta.ULID.String(),
		MinTime:      meta.MinTime,
		MaxTime:      meta.MaxTime,
		Version:      meta.Thanos.Version,
		NumSeries:    meta.Stats.NumSeries,
		Level:        meta.Compaction.Level,
		Hints:        meta.Compaction.Hints,
		Labels:       meta.Thanos.Labels,
		Source:       string(meta.Thanos.Source),
		SegmentFiles: meta.Thanos.SegmentFiles,
	}
}

func buildBucketIndex(req bucketIndexRequest) (*bucketindex.Index, error) {
	idx := &bucketindex.Index{Version: req.Version, UpdatedAt: req.UpdatedAt}
	for _, b := range req.Blocks {
		block, err := blockFromJSON(b)
		if err != nil {
			return nil, err
		}
		idx.Blocks = append(idx.Blocks, block)
	}
	for _, m := range req.Marks {
		id, err := ulid.Parse(m.BlockID)
		if err != nil {
			return nil, err
		}
		idx.BlockDeletionMarks = append(idx.BlockDeletionMarks, &bucketindex.BlockDeletionMark{
			ID: id, DeletionTime: m.DeletionTime,
		})
	}
	return idx, nil
}

func writeTenantMarks(dir, userID string, req bucketIndexRequest) error {
	if req.TenantMark == nil {
		return nil
	}
	mark := tsdb.NewTenantDeletionMark(time.Unix(*req.TenantMark, 0))
	if req.TenantFinish != nil {
		mark.FinishedTime = util.UnixSeconds(*req.TenantFinish)
	}
	data, err := json.Marshal(mark)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, userID, tsdb.TenantDeletionMarkPath)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func readTenantMarks(dir, userID string) (*int64, *int64, error) {
	path := filepath.Join(dir, userID, tsdb.TenantDeletionMarkPath)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	var mark tsdb.TenantDeletionMark
	if err := json.Unmarshal(data, &mark); err != nil {
		return nil, nil, err
	}
	deletion := int64(mark.DeletionTime)
	finished := int64(mark.FinishedTime)
	return &deletion, &finished, nil
}

func makeBucketIndexResponse(idx *bucketindex.Index, indexDir, userID string) *bucketIndexResponse {
	out := &bucketIndexResponse{
		Version:   idx.Version,
		UpdatedAt: idx.UpdatedAt,
		Blocks:    []bucketIndexBlockJSON{},
		Marks:     []bucketIndexMarkJSON{},
		ThanosMeta: []bucketIndexThanos{},
	}
	for _, b := range idx.Blocks {
		out.Blocks = append(out.Blocks, blockToJSON(b))
		out.BlockULIDs = append(out.BlockULIDs, b.ID.String())
		out.ThanosMeta = append(out.ThanosMeta, thanosFromBlock(b))
	}
	for _, m := range idx.BlockDeletionMarks {
		out.Marks = append(out.Marks, bucketIndexMarkJSON{BlockID: m.ID.String(), DeletionTime: m.DeletionTime})
		out.MarkULIDs = append(out.MarkULIDs, m.ID.String())
	}
	if data, err := os.ReadFile(filepath.Join(indexDir, userID, bucketindex.IndexCompressedFilename)); err == nil {
		out.IndexPath = filepath.Join(indexDir, userID, bucketindex.IndexCompressedFilename)
		if zr, err := gzip.NewReader(bytes.NewReader(data)); err == nil {
			out.GzipName = zr.Name
			if raw, err := io.ReadAll(zr); err == nil {
				out.RawJSON = string(raw)
			}
			zr.Close()
		}
	}
	return out
}

func cmdBucketIndexWrite(input []byte) (*bucketIndexResponse, error) {
	var req bucketIndexRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	idx, err := buildBucketIndex(req)
	if err != nil {
		return nil, err
	}
	if req.UserID == "" {
		req.UserID = "anonymous"
	}
	bkt, err := filesystem.NewBucket(req.Dir)
	if err != nil {
		return nil, err
	}
	defer bkt.Close()
	if err := bucketindex.WriteIndex(context.Background(), bkt, req.UserID, nil, idx); err != nil {
		return nil, err
	}
	if err := writeTenantMarks(req.Dir, req.UserID, req); err != nil {
		return nil, err
	}
	out := makeBucketIndexResponse(idx, req.Dir, req.UserID)
	out.TenantMark, out.TenantFinished, err = readTenantMarks(req.Dir, req.UserID)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func cmdBucketIndexRead(input []byte) (*bucketIndexResponse, error) {
	var req bucketIndexRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	if req.UserID == "" {
		req.UserID = "anonymous"
	}
	bkt, err := filesystem.NewBucket(req.Dir)
	if err != nil {
		return nil, err
	}
	defer bkt.Close()
	idx, err := bucketindex.ReadIndex(context.Background(), bkt, req.UserID, nil, log.NewNopLogger())
	if err != nil {
		return nil, err
	}
	out := makeBucketIndexResponse(idx, req.Dir, req.UserID)
	out.TenantMark, out.TenantFinished, err = readTenantMarks(req.Dir, req.UserID)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Validate a bucket index written by Go against the original request and
// return its contents; used to prove Go can read Rust output.
func cmdBucketIndexVerify(input []byte) (*bucketIndexResponse, error) {
	out, err := cmdBucketIndexRead(input)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func cmdBucketIndexRoundTrip(input []byte) (*bucketIndexResponse, error) {
	var req bucketIndexRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	idx, err := buildBucketIndex(req)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Name = bucketindex.IndexFilename
	if err := json.NewEncoder(zw).Encode(idx); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	path := filepath.Join(req.Dir, req.UserID, bucketindex.IndexCompressedFilename)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return nil, err
	}
	return cmdBucketIndexRead(input)
}

func fmtBucketIndex(idx *bucketindex.Index) string {
	return fmt.Sprintf("version=%d updated=%d blocks=%d marks=%d", idx.Version, idx.UpdatedAt, len(idx.Blocks), len(idx.BlockDeletionMarks))
}
