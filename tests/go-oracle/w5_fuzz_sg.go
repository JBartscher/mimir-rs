// SPDX-License-Identifier: AGPL-3.0-only
// Wave 5 compactor / store-gateway fuzz oracle: Go-side block verification and TSDB queries.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util/filepool"
)

type w5VerifyBlockIn struct {
	Dir string `json:"dir"`
}

type w5VerifyBlockOut struct {
	ULID          string   `json:"ulid"`
	MinTime       int64    `json:"min_time"`
	MaxTime       int64    `json:"max_time"`
	Level         int      `json:"level"`
	Sources       []string `json:"sources"`
	Parents       []string `json:"parents"`
	MetaSeries    uint64   `json:"meta_num_series"`
	MetaChunks    uint64   `json:"meta_num_chunks"`
	MetaSamples   uint64   `json:"meta_num_samples"`
	ActualSeries  uint64   `json:"actual_num_series"`
	ActualChunks  uint64   `json:"actual_num_chunks"`
	ActualSamples uint64   `json:"actual_num_samples"`
	Floats        uint64   `json:"float_samples"`
	Histograms    uint64   `json:"histogram_samples"`
	FloatHists    uint64   `json:"float_histogram_samples"`
	HealthErr     string   `json:"health_err"`
	CriticalErr   string   `json:"critical_err"`
	Issue347Err   string   `json:"issue347_err"`
	OOOChunksErr  string   `json:"out_of_order_chunks_err"`
	SymbolTable   uint64   `json:"symbol_table_size"`
	IndexFormat   int      `json:"index_format"`
	TotalSeries   int64    `json:"total_series"`
	OOOSeries     int      `json:"out_of_order_series"`
	OOOChunks     int      `json:"out_of_order_chunks"`
	DupChunks     int      `json:"duplicated_chunks"`
	OutsideChunks int      `json:"outside_chunks"`
	CompleteOut   int      `json:"complete_outside_chunks"`
	Issue347Out   int      `json:"issue347_outside_chunks"`
	OOOLabels     int      `json:"out_of_order_labels"`
	Issues        []string `json:"issues"`
}

func cmdW5VerifyBlock(input []byte) (*w5VerifyBlockOut, error) {
	var in w5VerifyBlockIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	ctx := context.Background()
	b, err := tsdb.OpenBlock(slog.New(slog.DiscardHandler), in.Dir, nil, tsdb.DefaultPostingsDecoderFactory)
	if err != nil {
		return nil, fmt.Errorf("open block: %w", err)
	}
	defer b.Close()
	meta := b.Meta()
	out := &w5VerifyBlockOut{
		ULID:        meta.ULID.String(),
		MinTime:     meta.MinTime,
		MaxTime:     meta.MaxTime,
		Level:       meta.Compaction.Level,
		Sources:     []string{},
		Parents:     []string{},
		Issues:      []string{},
		MetaSeries:  meta.Stats.NumSeries,
		MetaChunks:  meta.Stats.NumChunks,
		MetaSamples: meta.Stats.NumSamples,
	}
	for _, s := range meta.Compaction.Sources {
		out.Sources = append(out.Sources, s.String())
	}
	for _, p := range meta.Compaction.Parents {
		out.Parents = append(out.Parents, p.ULID.String())
	}
	issue := func(f string, args ...any) {
		if len(out.Issues) < 50 {
			out.Issues = append(out.Issues, fmt.Sprintf(f, args...))
		}
	}

	ir, err := b.Index()
	if err != nil {
		return nil, err
	}
	defer ir.Close()
	cr, err := b.Chunks()
	if err != nil {
		return nil, err
	}
	defer cr.Close()

	k, v := index.AllPostingsKey()
	p, err := ir.Postings(ctx, k, v)
	if err != nil {
		return nil, err
	}
	p = ir.SortedPostings(p)
	var (
		builder labels.ScratchBuilder
		chks    []chunks.Meta
		prev    labels.Labels
		first   = true
	)
	for p.Next() {
		if err := ir.Series(p.At(), &builder, &chks); err != nil {
			return nil, err
		}
		lset := builder.Labels()
		if !first && labels.Compare(prev, lset) >= 0 {
			issue("series out of order or duplicated: %s then %s", prev.String(), lset.String())
		}
		first = false
		prev = lset.Copy()
		out.ActualSeries++
		if len(chks) == 0 {
			issue("series %s has no chunks", lset.String())
		}
		lastSeen := false
		var lastMax int64
		for _, c := range chks {
			out.ActualChunks++
			if c.MinTime > c.MaxTime {
				issue("series %s chunk min>max", lset.String())
			}
			lastSeen, lastMax = true, c.MaxTime
			_ = lastSeen
			_ = lastMax
			ch, _, err := cr.ChunkOrIterable(c)
			if err != nil {
				return nil, fmt.Errorf("read chunk of %s: %w", lset.String(), err)
			}
			it := ch.Iterator(nil)
			var n int
			var firstT, lastT int64
			for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
				t := it.AtT()
				if n == 0 {
					firstT = t
				} else if t <= lastT {
					issue("series %s chunk samples not strictly increasing (%d <= %d)", lset.String(), t, lastT)
				}
				lastT = t
				n++
				switch vt {
				case chunkenc.ValFloat:
					out.Floats++
				case chunkenc.ValHistogram:
					out.Histograms++
					_, _ = it.AtHistogram(nil)
				case chunkenc.ValFloatHistogram:
					out.FloatHists++
					_, _ = it.AtFloatHistogram(nil)
				}
			}
			if err := it.Err(); err != nil {
				return nil, fmt.Errorf("iterate chunk of %s: %w", lset.String(), err)
			}
			out.ActualSamples += uint64(n)
			if n == 0 {
				issue("series %s has empty chunk", lset.String())
				continue
			}
			if firstT != c.MinTime || lastT != c.MaxTime {
				issue("series %s chunk meta [%d,%d] != actual [%d,%d]", lset.String(), c.MinTime, c.MaxTime, firstT, lastT)
			}
			if firstT < meta.MinTime || lastT >= meta.MaxTime {
				issue("series %s chunk [%d,%d] outside block [%d,%d)", lset.String(), firstT, lastT, meta.MinTime, meta.MaxTime)
			}
		}
	}
	if err := p.Err(); err != nil {
		return nil, err
	}
	if out.ActualSeries != out.MetaSeries || out.ActualChunks != out.MetaChunks || out.ActualSamples != out.MetaSamples {
		issue("meta stats %d/%d/%d != actual %d/%d/%d", out.MetaSeries, out.MetaChunks, out.MetaSamples, out.ActualSeries, out.ActualChunks, out.ActualSamples)
	}

	stats, err := block.GatherBlockHealthStats(ctx, log.NewNopLogger(), in.Dir, meta.MinTime, meta.MaxTime, true)
	if err != nil {
		return nil, fmt.Errorf("gather block health stats: %w", err)
	}
	out.SymbolTable = stats.SymbolTableSize
	out.IndexFormat = stats.IndexFormat
	out.TotalSeries = stats.TotalSeries
	out.OOOSeries = stats.OutOfOrderSeries
	out.OOOChunks = stats.OutOfOrderChunks
	out.DupChunks = stats.DuplicatedChunks
	out.OutsideChunks = stats.OutsideChunks
	out.CompleteOut = stats.CompleteOutsideChunks
	out.Issue347Out = stats.Issue347OutsideChunks
	out.OOOLabels = stats.OutOfOrderLabels
	if err := stats.AnyErr(); err != nil {
		out.HealthErr = err.Error()
	}
	if err := stats.CriticalErr(); err != nil {
		out.CriticalErr = err.Error()
	}
	if err := stats.Issue347OutsideChunksErr(); err != nil {
		out.Issue347Err = err.Error()
	}
	if err := stats.OutOfOrderChunksErr(); err != nil {
		out.OOOChunksErr = err.Error()
	}
	return out, nil
}

type w5MatcherJSON struct {
	Type  int    `json:"type"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

type w5QueryJSON struct {
	Kind     string          `json:"kind"`
	MinTime  int64           `json:"min_time"`
	MaxTime  int64           `json:"max_time"`
	Matchers []w5MatcherJSON `json:"matchers"`
	Label    string          `json:"label"`
}

type w5QueryIn struct {
	Dir     string        `json:"dir"`
	Queries []w5QueryJSON `json:"queries"`
}

type w5SeriesJSON struct {
	Labels     []LabelJSON     `json:"labels"`
	Samples    [][2]int64      `json:"samples"`
	Histograms []HistogramJSON `json:"histograms"`
}

type w5QueryResult struct {
	Series []w5SeriesJSON `json:"series"`
	Values []string       `json:"values"`
	Err    string         `json:"err,omitempty"`
}

type w5QueryOut struct {
	BlockULIDs []string        `json:"block_ulids"`
	Results    []w5QueryResult `json:"results"`
}

// Label and value strings may alias the memory-mapped index; copy them before the DB is closed.
func w5CloneLabels(in []LabelJSON) []LabelJSON {
	out := make([]LabelJSON, len(in))
	for i, l := range in {
		out[i] = LabelJSON{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)}
	}
	return out
}

func w5CloneStrings(in []string) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.Clone(s)
	}
	return out
}

func w5ToMatchers(in []w5MatcherJSON) ([]*labels.Matcher, error) {
	out := make([]*labels.Matcher, 0, len(in))
	for _, m := range in {
		lm, err := labels.NewMatcher(labels.MatchType(m.Type), m.Name, m.Value)
		if err != nil {
			return nil, err
		}
		out = append(out, lm)
	}
	return out, nil
}

func cmdW5TSDBQuery(input []byte) (*w5QueryOut, error) {
	var in w5QueryIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	ctx := context.Background()
	db, err := tsdb.OpenDBReadOnly(in.Dir, "", slog.New(slog.DiscardHandler))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	blocks, err := db.Blocks()
	if err != nil {
		return nil, err
	}
	out := &w5QueryOut{BlockULIDs: []string{}, Results: []w5QueryResult{}}
	for _, b := range blocks {
		out.BlockULIDs = append(out.BlockULIDs, b.Meta().ULID.String())
	}
	sort.Strings(out.BlockULIDs)

	for _, qj := range in.Queries {
		res := w5QueryResult{Series: []w5SeriesJSON{}, Values: []string{}}
		ms, err := w5ToMatchers(qj.Matchers)
		if err != nil {
			res.Err = err.Error()
			out.Results = append(out.Results, res)
			continue
		}
		q, err := db.Querier(qj.MinTime, qj.MaxTime)
		if err != nil {
			return nil, err
		}
		switch qj.Kind {
		case "select":
			ss := q.Select(ctx, true, &storage.SelectHints{Start: qj.MinTime, End: qj.MaxTime}, ms...)
			for ss.Next() {
				s := ss.At()
				entry := w5SeriesJSON{Labels: w5CloneLabels(fromPromLabels(s.Labels()))}
				it := s.Iterator(nil)
				for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
					switch vt {
					case chunkenc.ValFloat:
						t, v := it.At()
						entry.Samples = append(entry.Samples, [2]int64{t, int64(math.Float64bits(v))})
					case chunkenc.ValHistogram:
						t, h := it.AtHistogram(nil)
						entry.Histograms = append(entry.Histograms, fromPromHistogram(t, h))
					case chunkenc.ValFloatHistogram:
						t, fh := it.AtFloatHistogram(nil)
						entry.Histograms = append(entry.Histograms, fromPromFloatHistogram(t, fh))
					}
				}
				if err := it.Err(); err != nil {
					res.Err = err.Error()
					break
				}
				if len(entry.Samples) > 0 || len(entry.Histograms) > 0 {
					res.Series = append(res.Series, entry)
				}
			}
			if err := ss.Err(); err != nil {
				res.Err = err.Error()
			}
		case "label_names":
			names, _, err := q.LabelNames(ctx, nil, ms...)
			if err != nil {
				res.Err = err.Error()
			}
			res.Values = append(res.Values, w5CloneStrings(names)...)
		case "label_values":
			vals, _, err := q.LabelValues(ctx, qj.Label, nil, ms...)
			if err != nil {
				res.Err = err.Error()
			}
			res.Values = append(res.Values, w5CloneStrings(vals)...)
		default:
			res.Err = "unknown kind " + qj.Kind
		}
		_ = q.Close()
		out.Results = append(out.Results, res)
	}
	return out, nil
}

type w5ShardOfIn struct {
	Labels [][]LabelJSON `json:"labels"`
	Shards uint64        `json:"shards"`
}

type w5ShardOfOut struct {
	Hashes []uint64 `json:"hashes"`
	Shard  []uint64 `json:"shard"`
}

func cmdW5ShardOf(input []byte) (*w5ShardOfOut, error) {
	var in w5ShardOfIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := &w5ShardOfOut{Hashes: []uint64{}, Shard: []uint64{}}
	for _, l := range in.Labels {
		h := labels.StableHash(toPromLabels(l))
		out.Hashes = append(out.Hashes, h)
		if in.Shards > 0 {
			out.Shard = append(out.Shard, h%in.Shards)
		}
	}
	return out, nil
}

type w5SparseBuildIn struct {
	IndexPath    string `json:"index_path"`
	SparseFactor int    `json:"sparse_factor"`
}

// cmdW5SparseBuild builds the sparse index-header Go's compactor would write for a block index.
func cmdW5SparseBuild(input []byte) (*sparseReadResponse, error) {
	var req w5SparseBuildIn
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	indexBytes, err := os.ReadFile(req.IndexPath)
	if err != nil {
		return nil, err
	}
	toc, err := index.NewTOCFromByteSlice(w4ByteSlice(indexBytes))
	if err != nil {
		return nil, err
	}
	factory := streamencoding.NewFilePoolDecbufFactory(req.IndexPath, 1, filepool.NewFilePoolMetrics(nil))
	defer factory.Close()
	ss, pp, err := sparseForIndex(factory, int(toc.Symbols), int(toc.PostingsTable), toc.LabelIndicesTable, req.SparseFactor)
	if err != nil {
		return nil, err
	}
	symProto := streamindex.SparseSymbolsToProto(ss)
	ppProto := streamindex.SparsePostingsOffsetsTableToProto(pp, req.SparseFactor)
	out := &sparseReadResponse{
		SymbolsCount:   int(symProto.SymbolsCount),
		SymbolOffsets:  append([]int64{}, symProto.Offsets...),
		SamplingFactor: ppProto.PostingOffsetInMemorySampling,
		Postings:       map[string]sparsePosting{},
	}
	for name, p := range ppProto.Postings {
		entry := sparsePosting{LastValOffset: p.LastValOffset}
		for _, off := range p.Offsets {
			entry.Offsets = append(entry.Offsets, sparseOffset{Value: off.Value, TableOff: off.TableOff})
		}
		out.Postings[name] = entry
	}
	return out, nil
}
