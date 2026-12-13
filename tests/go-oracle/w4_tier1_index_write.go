// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 index/index-header writer oracle commands.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/grafana/mimir/pkg/storage/indexheader"
)

type w4IndexChunkJSON struct {
	RefID   uint64 `json:"ref_id"`
	MinTime int64  `json:"min_time"`
	MaxTime int64  `json:"max_time"`
}

type w4IndexSeriesJSON struct {
	RefID  uint64             `json:"ref_id"`
	Labels []LabelJSON        `json:"labels"`
	Chunks []w4IndexChunkJSON `json:"chunks"`
}

type w4IndexWriteRequest struct {
	Path   string              `json:"path"`
	Series []w4IndexSeriesJSON `json:"series"`
}

type w4IndexWriteResponse struct {
	Version int    `json:"version"`
	Symbols int    `json:"symbols"`
	Series  int    `json:"series"`
	Path    string `json:"path"`
	Error   string `json:"error,omitempty"`
}

func cmdIndexWrite(input []byte) (*w4IndexWriteResponse, error) {
	var req w4IndexWriteRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := &w4IndexWriteResponse{Path: req.Path, Version: 2}
	if err := os.MkdirAll(filepath.Dir(req.Path), 0o755); err != nil {
		out.Error = err.Error()
		return out, nil
	}

	symbolSet := map[string]struct{}{}
	type builtSeries struct {
		labels labels.Labels
		chunks []chunks.Meta
	}
	built := make([]builtSeries, 0, len(req.Series))
	for _, s := range req.Series {
		ls := make([]labels.Label, 0, len(s.Labels))
		for _, l := range s.Labels {
			ls = append(ls, labels.Label{Name: l.Name, Value: l.Value})
			symbolSet[l.Name] = struct{}{}
			symbolSet[l.Value] = struct{}{}
		}
		lbls := labels.New(ls...)
		cms := make([]chunks.Meta, 0, len(s.Chunks))
		for _, c := range s.Chunks {
			cms = append(cms, chunks.Meta{
				Ref:     chunks.ChunkRef(c.RefID),
				MinTime: c.MinTime,
				MaxTime: c.MaxTime,
			})
		}
		built = append(built, builtSeries{labels: lbls, chunks: cms})
	}
	sort.Slice(built, func(i, j int) bool { return labels.Compare(built[i].labels, built[j].labels) < 0 })
	symbols := make([]string, 0, len(symbolSet))
	for s := range symbolSet {
		symbols = append(symbols, s)
	}
	sort.Strings(symbols)

	w, err := index.NewWriter(context.Background(), req.Path)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	for _, sym := range symbols {
		if err := w.AddSymbol(sym); err != nil {
			out.Error = err.Error()
			return out, nil
		}
	}
	for i, s := range built {
		if err := w.AddSeries(storage.SeriesRef(i+1), s.labels, s.chunks...); err != nil {
			out.Error = err.Error()
			return out, nil
		}
	}
	if err := w.Close(); err != nil {
		out.Error = err.Error()
		return out, nil
	}
	out.Symbols = len(symbols)
	out.Series = len(built)
	return out, nil
}

type w4IndexHeaderWriteRequest struct {
	Dir          string `json:"dir"`
	BlockID      string `json:"block_id"`
	Version      int    `json:"version"`
	Sparse       bool   `json:"sparse,omitempty"`
	SparseFactor int    `json:"sparse_factor,omitempty"`
}

type w4IndexHeaderWriteResponse struct {
	IndexPath string `json:"index_path"`
	HeaderPath string `json:"header_path,omitempty"`
	SparsePath string `json:"sparse_path,omitempty"`
	Error      string `json:"error,omitempty"`
}

func cmdIndexHeaderWrite(input []byte) (*w4IndexHeaderWriteResponse, error) {
	var req w4IndexHeaderWriteRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	if req.Version == 0 {
		req.Version = 1
	}
	id, err := ulid.Parse(req.BlockID)
	if err != nil {
		return nil, err
	}
	out := &w4IndexHeaderWriteResponse{}
	blockDir := filepath.Join(req.Dir, req.BlockID)
	out.IndexPath = filepath.Join(blockDir, "index")
	if req.Sparse {
		factor := req.SparseFactor
		if factor == 0 {
			factor = 32
		}
		out.SparsePath = filepath.Join(blockDir, "sparse-index-header")
		if err := indexheader.BuildAndWriteSparseHeaderFromTSDBIndex(
			context.Background(), id, req.Dir, factor, log.NewNopLogger(),
		); err != nil {
			out.Error = err.Error()
			return out, nil
		}
		return out, nil
	}

	bkt, err := filesystem.NewBucket(req.Dir)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	defer bkt.Close()
	if err := indexheader.WriteBinary(context.Background(), bkt, id, blockDir, req.Version); err != nil {
		out.Error = err.Error()
		return out, nil
	}
	name := "index-header"
	if req.Version != 1 {
		name = fmt.Sprintf("index-header-v%d", req.Version)
	}
	out.HeaderPath = filepath.Join(blockDir, name)
	return out, nil
}