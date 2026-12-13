// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 differential oracle subcommands.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/grafana/mimir/pkg/storage/indexheader"
	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
	"github.com/grafana/mimir/pkg/util/filepool"
)

var w4Logger = log.NewNopLogger()

type labelJSON struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type indexHeaderReadRequest struct {
	IndexHeaderPath string      `json:"index_header_path"`
	IndexPath       string      `json:"index_path,omitempty"`
	SparsePath      string      `json:"sparse_path,omitempty"`
	SparseFactor    int         `json:"sparse_factor,omitempty"`
	SymbolIDs       []uint32    `json:"symbol_ids,omitempty"`
	Postings        []labelJSON `json:"postings,omitempty"`
}

type sparseReadRequest struct {
	SparsePath   string `json:"sparse_path"`
	SparseFactor int    `json:"sparse_factor,omitempty"`
}

type sparseOffset struct {
	Value    string `json:"value"`
	TableOff int64  `json:"table_off"`
}

type sparsePosting struct {
	Offsets       []sparseOffset `json:"offsets"`
	LastValOffset int64          `json:"last_val_offset"`
}

type sparseReadResponse struct {
	SymbolsCount   int                      `json:"symbols_count"`
	SymbolOffsets  []int64                  `json:"symbol_offsets"`
	Postings       map[string]sparsePosting `json:"postings"`
	SamplingFactor int64                    `json:"sampling_factor"`
	Error          string                   `json:"error,omitempty"`
}

type indexHeaderReadResponse struct {
	Version      int                 `json:"version"`
	Symbols      map[string]string   `json:"symbols"`
	SymbolErrors map[string]string   `json:"symbol_errors"`
	LabelNames   []string            `json:"label_names"`
	LabelValues  map[string][]string `json:"label_values"`
	Postings     map[string][2]int64 `json:"postings"`
	Missing      []string            `json:"missing_postings"`
	Errors       []string            `json:"errors"`
}

func loadSparseProto(gz []byte) (*indexheaderpb.Sparse, error) {
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	out := &indexheaderpb.Sparse{}
	return out, out.Unmarshal(raw)
}

func sparseFromProto(proto *indexheaderpb.Sparse, factor int) (streamindex.SparseSymbols, map[string]*streamindex.SparseTableOffsetsForLabel, error) {
	ss, err := streamindex.SparseSymbolsFromProto(proto.Symbols)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}
	pp, err := streamindex.SparsePostingsOffsetsTableFromProto(proto.PostingsOffsetTable, factor)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}
	return ss, pp, nil
}

func sparseForIndex(factory streamencoding.DecbufFactory, symbolsOffset, postingsOffset int, postingsListEnd uint64, factor int) (streamindex.SparseSymbols, map[string]*streamindex.SparseTableOffsetsForLabel, error) {
	ss, err := streamindex.SparseValuesFromSymbolsTable(context.Background(), factory, symbolsOffset, false)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}
	pp, err := streamindex.SparseValuesFromPostingsOffsetsTable(context.Background(), factory, postingsOffset, postingsListEnd, factor, false)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}
	return ss, pp, nil
}

type w4ByteSlice []byte

func (b w4ByteSlice) Len() int                  { return len(b) }
func (b w4ByteSlice) Range(start, end int) []byte { return b[start:end] }

func cmdIndexHeaderRead(input []byte) (*indexHeaderReadResponse, error) {
	var req indexHeaderReadRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	if req.SparseFactor == 0 {
		req.SparseFactor = 32
	}
	out := &indexHeaderReadResponse{
		Symbols:      map[string]string{},
		SymbolErrors: map[string]string{},
		LabelValues:  map[string][]string{},
		Postings:     map[string][2]int64{},
	}

	factory := streamencoding.NewFilePoolDecbufFactory(req.IndexHeaderPath, 1, filepool.NewFilePoolMetrics(nil))
	defer factory.Close()
	toc, version, err := indexheader.TOCFromIndexHeader(
		context.Background(), crc32.MakeTable(crc32.Castagnoli), factory, w4Logger,
	)
	if err != nil {
		return nil, err
	}
	out.Version = version

	// v2 index-headers store only symbols; the postings offset table lives in
	// the TSDB index in object storage. Read that table from the index when the
	// caller provides it, matching the store-gateway's real v2 read path.
	postingsFactory := factory
	postingsTOC := toc
	if version == 2 {
		if req.IndexPath == "" {
			return nil, fmt.Errorf("index_path is required for v2 index-headers")
		}
		indexBytes, err := os.ReadFile(req.IndexPath)
		if err != nil {
			return nil, err
		}
		indexTOC, err := index.NewTOCFromByteSlice(w4ByteSlice(indexBytes))
		if err != nil {
			return nil, err
		}
		postingsFactory = streamencoding.NewFilePoolDecbufFactory(req.IndexPath, 1, filepool.NewFilePoolMetrics(nil))
		defer postingsFactory.Close()
		postingsTOC = &indexheader.TOCCompat{
			IndexVersion:        2,
			Symbols:             uint64(indexTOC.Symbols),
			PostingsListEnd:     indexTOC.LabelIndicesTable,
			PostingsOffsetTable: uint64(indexTOC.PostingsTable),
		}
	}

	var ss streamindex.SparseSymbols
	var pp map[string]*streamindex.SparseTableOffsetsForLabel
	if req.SparsePath != "" {
		data, err := os.ReadFile(req.SparsePath)
		if err != nil {
			return nil, err
		}
		proto, err := loadSparseProto(data)
		if err != nil {
			return nil, err
		}
		ss, pp, err = sparseFromProto(proto, req.SparseFactor)
		if err != nil {
			return nil, err
		}
	} else {
		ss, err = streamindex.SparseValuesFromSymbolsTable(context.Background(), factory, int(toc.Symbols), false)
		if err != nil {
			return nil, err
		}
		pp, err = streamindex.SparseValuesFromPostingsOffsetsTable(context.Background(), postingsFactory, int(postingsTOC.PostingsOffsetTable), postingsTOC.PostingsListEnd, req.SparseFactor, false)
		if err != nil {
			return nil, err
		}
	}

	symTable, err := streamindex.NewSymbolsTableReader(index.FormatV2, factory, int(toc.Symbols), ss)
	if err != nil {
		return nil, err
	}
	for _, id := range req.SymbolIDs {
		s, err := symTable.Lookup(id)
		if err != nil {
			out.SymbolErrors[fmt.Sprint(id)] = err.Error()
		} else {
			out.Symbols[fmt.Sprint(id)] = s
		}
	}

	postings, err := streamindex.NewPostingsOffsetsTableReader(
		index.FormatV2, postingsFactory, int(postingsTOC.PostingsOffsetTable), pp, req.SparseFactor,
	)
	if err != nil {
		return nil, err
	}
	names, err := postings.LabelNames()
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	out.LabelNames = names
	for _, name := range names {
		vals, err := postings.LabelValuesOffsets(context.Background(), name, "", nil)
		if err != nil {
			out.Errors = append(out.Errors, fmt.Sprintf("label values %q: %v", name, err))
			continue
		}
		values := make([]string, 0, len(vals))
		for _, v := range vals {
			values = append(values, v.LabelValue)
		}
		out.LabelValues[name] = values
	}
	for _, lv := range req.Postings {
		r, found, err := postings.PostingsOffset(context.Background(), lv.Name, lv.Value)
		if err != nil {
			out.Errors = append(out.Errors, fmt.Sprintf("postings %q=%q: %v", lv.Name, lv.Value, err))
			continue
		}
		key := lv.Name + "=" + lv.Value
		if !found {
			out.Missing = append(out.Missing, key)
			continue
		}
		out.Postings[key] = [2]int64{r.Start, r.End}
	}
	return out, nil
}

func cmdSparseRead(input []byte) (*sparseReadResponse, error) {
	var req sparseReadRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	if req.SparseFactor == 0 {
		req.SparseFactor = 32
	}
	out := &sparseReadResponse{Postings: map[string]sparsePosting{}}
	data, err := os.ReadFile(req.SparsePath)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	proto, err := loadSparseProto(data)
	if err != nil {
		out.Error = err.Error()
		return out, nil
	}
	out.SymbolsCount = int(proto.Symbols.SymbolsCount)
	out.SymbolOffsets = append(out.SymbolOffsets, proto.Symbols.Offsets...)
	out.SamplingFactor = proto.PostingsOffsetTable.PostingOffsetInMemorySampling
	for name, p := range proto.PostingsOffsetTable.Postings {
		entry := sparsePosting{LastValOffset: p.LastValOffset}
		for _, off := range p.Offsets {
			entry.Offsets = append(entry.Offsets, sparseOffset{Value: off.Value, TableOff: off.TableOff})
		}
		out.Postings[name] = entry
	}
	// Also validate the proto can be turned into the in-memory representation.
	_, _, err = sparseFromProto(proto, req.SparseFactor)
	if err != nil {
		out.Error = err.Error()
	}
	return out, nil
}

func cmdW4Version(_ []byte) (string, error) {
	return "w4-tier1-oracle-v1", nil
}

// keep imports used in this file explicit
var _ = base64.StdEncoding
var _ = labels.Label{}
var _ = time.Unix
