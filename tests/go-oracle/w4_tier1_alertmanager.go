// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 Alertmanager state and gossip protobuf oracle.
package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb"
	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/silence/silencepb"
)

type w4Timestamp struct {
	Seconds int64 `json:"seconds"`
	Nanos   int32 `json:"nanos"`
}

type w4Receiver struct {
	GroupName   string `json:"group_name"`
	Integration string `json:"integration"`
	Idx         uint32 `json:"idx"`
}

type w4NflogEntry struct {
	GroupKey      string                    `json:"group_key_b64"`
	Receiver      *w4Receiver               `json:"receiver,omitempty"`
	GroupHash     string                    `json:"group_hash_b64"`
	Resolved      bool                      `json:"resolved"`
	Timestamp     *w4Timestamp              `json:"timestamp,omitempty"`
	FiringAlerts  []uint64                  `json:"firing_alerts,omitempty"`
	ResolvedAlerts []uint64                 `json:"resolved_alerts,omitempty"`
	ReceiverData  map[string]w4ReceiverData `json:"receiver_data,omitempty"`
}

type w4ReceiverData struct {
	Kind   string  `json:"kind"`
	Str    string  `json:"str,omitempty"`
	Int    int64   `json:"int,omitempty"`
	Double float64 `json:"double,omitempty"`
}

type w4MeshEntry struct {
	Entry     *w4NflogEntry `json:"entry,omitempty"`
	ExpiresAt *w4Timestamp  `json:"expires_at,omitempty"`
}

type w4Matcher struct {
	Type    int32  `json:"type"`
	Name    string `json:"name"`
	Pattern string `json:"pattern"`
}

type w4Comment struct {
	Author    string       `json:"author"`
	Comment   string       `json:"comment"`
	Timestamp *w4Timestamp `json:"timestamp,omitempty"`
}

type w4MatcherSet struct {
	Matchers []w4Matcher `json:"matchers"`
}

type w4Silence struct {
	ID                  string            `json:"id"`
	Matchers            []w4Matcher       `json:"matchers,omitempty"`
	StartsAt            *w4Timestamp      `json:"starts_at,omitempty"`
	EndsAt              *w4Timestamp      `json:"ends_at,omitempty"`
	UpdatedAt           *w4Timestamp      `json:"updated_at,omitempty"`
	Comments            []w4Comment       `json:"comments,omitempty"`
	CreatedBy           string            `json:"created_by,omitempty"`
	Comment             string            `json:"comment,omitempty"`
	Annotations         map[string]string `json:"annotations,omitempty"`
	MatcherSets         []w4MatcherSet    `json:"matcher_sets,omitempty"`
	ReceiverMatcherSets []w4MatcherSet    `json:"receiver_matcher_sets,omitempty"`
}

type w4MeshSilence struct {
	Silence   *w4Silence   `json:"silence,omitempty"`
	ExpiresAt *w4Timestamp `json:"expires_at,omitempty"`
}

type w4Part struct {
	Key  string `json:"key"`
	Data string `json:"data_b64"`
}

type w4FullState struct {
	Parts []w4Part `json:"parts"`
}

type w4AlertmanagerReq struct {
	Kind              string         `json:"kind"`
	NflogEntry        *w4NflogEntry  `json:"nflog_entry,omitempty"`
	MeshEntry         *w4MeshEntry   `json:"mesh_entry,omitempty"`
	Silence           *w4Silence     `json:"silence,omitempty"`
	MeshSilence       *w4MeshSilence `json:"mesh_silence,omitempty"`
	FullState         *w4FullState   `json:"full_state,omitempty"`
	UpdateStatus      *int32         `json:"update_status,omitempty"`
	UpdateError       string         `json:"update_error,omitempty"`
	ReadStatus        *int32         `json:"read_status,omitempty"`
	ReadError         string         `json:"read_error,omitempty"`
	ReadState         *w4FullState   `json:"read_state,omitempty"`
	DataBase64        string         `json:"data_b64,omitempty"`
	ZeroTime          bool           `json:"zero_time,omitempty"`
	ZeroTimeUnixNanos bool           `json:"zero_time_unix_nanos,omitempty"`
}

type w4AlertmanagerResp struct {
	DataBase64 string         `json:"data_b64,omitempty"`
	Decoded    *w4AlertmanagerReq `json:"decoded,omitempty"`
	Error      string         `json:"error,omitempty"`
}

func w4ts(t *w4Timestamp) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return &timestamppb.Timestamp{Seconds: t.Seconds, Nanos: t.Nanos}
}

func w4tsFrom(t *timestamppb.Timestamp) *w4Timestamp {
	if t == nil {
		return nil
	}
	return &w4Timestamp{Seconds: t.Seconds, Nanos: t.Nanos}
}

func w4Bytes(s string) []byte {
	if s == "" {
		return nil
	}
	b, _ := base64.StdEncoding.DecodeString(s)
	return b
}

func w4B64(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(b)
}

func w4MatcherToGo(m w4Matcher) *silencepb.Matcher {
	return &silencepb.Matcher{Type: silencepb.Matcher_Type(m.Type), Name: m.Name, Pattern: m.Pattern}
}

func w4MatcherFromGo(m *silencepb.Matcher) w4Matcher {
	if m == nil {
		return w4Matcher{}
	}
	return w4Matcher{Type: int32(m.Type), Name: m.Name, Pattern: m.Pattern}
}

func w4MatcherSetToGo(s w4MatcherSet) *silencepb.MatcherSet {
	out := &silencepb.MatcherSet{}
	for _, m := range s.Matchers {
		out.Matchers = append(out.Matchers, w4MatcherToGo(m))
	}
	return out
}

func w4MatcherSetFromGo(s *silencepb.MatcherSet) w4MatcherSet {
	out := w4MatcherSet{}
	if s == nil {
		return out
	}
	for _, m := range s.Matchers {
		out.Matchers = append(out.Matchers, w4MatcherFromGo(m))
	}
	return out
}

func w4NflogToGo(in *w4NflogEntry) *nflogpb.Entry {
	if in == nil {
		return nil
	}
	out := &nflogpb.Entry{
		GroupKey:       w4Bytes(in.GroupKey),
		GroupHash:      w4Bytes(in.GroupHash),
		Resolved:       in.Resolved,
		Timestamp:      w4ts(in.Timestamp),
		FiringAlerts:   append([]uint64(nil), in.FiringAlerts...),
		ResolvedAlerts: append([]uint64(nil), in.ResolvedAlerts...),
	}
	if in.Receiver != nil {
		out.Receiver = &nflogpb.Receiver{
			GroupName: in.Receiver.GroupName, Integration: in.Receiver.Integration, Idx: in.Receiver.Idx,
		}
	}
	if len(in.ReceiverData) > 0 {
		out.ReceiverData = map[string]*nflogpb.ReceiverDataValue{}
		for k, v := range in.ReceiverData {
			out.ReceiverData[k] = w4ReceiverDataToGo(v)
		}
	}
	return out
}

func w4NflogFromGo(in *nflogpb.Entry) *w4NflogEntry {
	if in == nil {
		return nil
	}
	out := &w4NflogEntry{
		GroupKey:       w4B64(in.GroupKey),
		GroupHash:      w4B64(in.GroupHash),
		Resolved:       in.Resolved,
		Timestamp:      w4tsFrom(in.Timestamp),
		FiringAlerts:   append([]uint64(nil), in.FiringAlerts...),
		ResolvedAlerts: append([]uint64(nil), in.ResolvedAlerts...),
	}
	if in.Receiver != nil {
		out.Receiver = &w4Receiver{
			GroupName: in.Receiver.GroupName, Integration: in.Receiver.Integration, Idx: in.Receiver.Idx,
		}
	}
	if len(in.ReceiverData) > 0 {
		out.ReceiverData = map[string]w4ReceiverData{}
		for k, v := range in.ReceiverData {
			out.ReceiverData[k] = w4ReceiverDataFromGo(v)
		}
	}
	return out
}

func w4ReceiverDataToGo(v w4ReceiverData) *nflogpb.ReceiverDataValue {
	out := &nflogpb.ReceiverDataValue{}
	switch v.Kind {
	case "str":
		out.Value = &nflogpb.ReceiverDataValue_StrVal{StrVal: v.Str}
	case "int":
		out.Value = &nflogpb.ReceiverDataValue_IntVal{IntVal: v.Int}
	case "double":
		out.Value = &nflogpb.ReceiverDataValue_DoubleVal{DoubleVal: v.Double}
	}
	return out
}

func w4ReceiverDataFromGo(v *nflogpb.ReceiverDataValue) w4ReceiverData {
	out := w4ReceiverData{}
	if v == nil {
		return out
	}
	switch val := v.Value.(type) {
	case *nflogpb.ReceiverDataValue_StrVal:
		out.Kind = "str"
		out.Str = val.StrVal
	case *nflogpb.ReceiverDataValue_IntVal:
		out.Kind = "int"
		out.Int = val.IntVal
	case *nflogpb.ReceiverDataValue_DoubleVal:
		out.Kind = "double"
		out.Double = val.DoubleVal
	}
	return out
}

func w4SilenceToGo(in *w4Silence) *silencepb.Silence {
	if in == nil {
		return nil
	}
	out := &silencepb.Silence{
		Id:        in.ID,
		StartsAt:  w4ts(in.StartsAt),
		EndsAt:    w4ts(in.EndsAt),
		UpdatedAt: w4ts(in.UpdatedAt),
		CreatedBy: in.CreatedBy,
		Comment:   in.Comment,
	}
	for _, m := range in.Matchers {
		out.Matchers = append(out.Matchers, w4MatcherToGo(m))
	}
	for _, c := range in.Comments {
		out.Comments = append(out.Comments, &silencepb.Comment{
			Author: c.Author, Comment: c.Comment, Timestamp: w4ts(c.Timestamp),
		})
	}
	if len(in.Annotations) > 0 {
		out.Annotations = map[string]string{}
		for k, v := range in.Annotations {
			out.Annotations[k] = v
		}
	}
	for _, s := range in.MatcherSets {
		out.MatcherSets = append(out.MatcherSets, w4MatcherSetToGo(s))
	}
	for _, s := range in.ReceiverMatcherSets {
		out.ReceiverMatcherSets = append(out.ReceiverMatcherSets, w4MatcherSetToGo(s))
	}
	return out
}

func w4SilenceFromGo(in *silencepb.Silence) *w4Silence {
	if in == nil {
		return nil
	}
	out := &w4Silence{
		ID:        in.Id,
		StartsAt:  w4tsFrom(in.StartsAt),
		EndsAt:    w4tsFrom(in.EndsAt),
		UpdatedAt: w4tsFrom(in.UpdatedAt),
		CreatedBy: in.CreatedBy,
		Comment:   in.Comment,
	}
	for _, m := range in.Matchers {
		out.Matchers = append(out.Matchers, w4MatcherFromGo(m))
	}
	for _, c := range in.Comments {
		if c == nil {
			continue
		}
		out.Comments = append(out.Comments, w4Comment{
			Author: c.Author, Comment: c.Comment, Timestamp: w4tsFrom(c.Timestamp),
		})
	}
	if len(in.Annotations) > 0 {
		out.Annotations = map[string]string{}
		for k, v := range in.Annotations {
			out.Annotations[k] = v
		}
	}
	for _, s := range in.MatcherSets {
		out.MatcherSets = append(out.MatcherSets, w4MatcherSetFromGo(s))
	}
	for _, s := range in.ReceiverMatcherSets {
		out.ReceiverMatcherSets = append(out.ReceiverMatcherSets, w4MatcherSetFromGo(s))
	}
	return out
}

func w4FullStateToGo(in *w4FullState) *clusterpb.FullState {
	if in == nil {
		return nil
	}
	out := &clusterpb.FullState{}
	for _, p := range in.Parts {
		out.Parts = append(out.Parts, &clusterpb.Part{Key: p.Key, Data: w4Bytes(p.Data)})
	}
	return out
}

func w4FullStateFromGo(in *clusterpb.FullState) *w4FullState {
	if in == nil {
		return nil
	}
	out := &w4FullState{}
	for _, p := range in.Parts {
		if p == nil {
			continue
		}
		out.Parts = append(out.Parts, w4Part{Key: p.Key, Data: w4B64(p.Data)})
	}
	return out
}

func w4ZeroTime() time.Time { return time.Time{} }

var w4DeterministicProto = proto.MarshalOptions{Deterministic: true}

func cmdAlertmanagerEncode(input []byte) (*w4AlertmanagerResp, error) {
	var req w4AlertmanagerReq
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	resp := &w4AlertmanagerResp{}
	var msg proto.Message
	switch req.Kind {
	case "nflog_entry":
		msg = w4NflogToGo(req.NflogEntry)
	case "mesh_entry":
		entry := w4NflogToGo(req.MeshEntry.Entry)
		msg = &nflogpb.MeshEntry{Entry: entry, ExpiresAt: w4ts(req.MeshEntry.ExpiresAt)}
	case "silence":
		if req.ZeroTime && req.Silence != nil {
			req.Silence.StartsAt = w4tsFrom(timestamppb.New(w4ZeroTime()))
			req.Silence.EndsAt = w4tsFrom(timestamppb.New(w4ZeroTime()))
			req.Silence.UpdatedAt = w4tsFrom(timestamppb.New(w4ZeroTime()))
		}
		msg = w4SilenceToGo(req.Silence)
	case "mesh_silence":
		var silence *silencepb.Silence
		if req.MeshSilence != nil {
			silence = w4SilenceToGo(req.MeshSilence.Silence)
			if req.ZeroTime && silence != nil {
				silence.StartsAt = timestamppb.New(w4ZeroTime())
				silence.EndsAt = timestamppb.New(w4ZeroTime())
				silence.UpdatedAt = timestamppb.New(w4ZeroTime())
			}
		}
		msg = &silencepb.MeshSilence{Silence: silence, ExpiresAt: w4ts(req.MeshSilence.ExpiresAt)}
	case "full_state":
		msg = w4FullStateToGo(req.FullState)
	case "alertmanager_update_response":
		status := alertmanagerpb.UpdateStateStatus_OK
		if req.UpdateStatus != nil {
			status = alertmanagerpb.UpdateStateStatus(*req.UpdateStatus)
		}
		msg = &alertmanagerpb.UpdateStateResponse{Status: status, Error: req.UpdateError}
	case "alertmanager_read_response":
		status := alertmanagerpb.ReadStateStatus_READ_OK
		if req.ReadStatus != nil {
			status = alertmanagerpb.ReadStateStatus(*req.ReadStatus)
		}
		msg = &alertmanagerpb.ReadStateResponse{
			Status: status, Error: req.ReadError, State: w4FullStateToGo(req.ReadState),
		}
	default:
		return nil, fmt.Errorf("unknown alertmanager kind %q", req.Kind)
	}
	data, err := w4DeterministicProto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	resp.DataBase64 = w4B64(data)
	return resp, nil
}

func cmdAlertmanagerDecode(input []byte) (*w4AlertmanagerResp, error) {
	var req w4AlertmanagerReq
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	data := w4Bytes(req.DataBase64)
	resp := &w4AlertmanagerResp{}
	decoded := &w4AlertmanagerReq{Kind: req.Kind}
	switch req.Kind {
	case "nflog_entry":
		msg := &nflogpb.Entry{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		decoded.NflogEntry = w4NflogFromGo(msg)
	case "mesh_entry":
		msg := &nflogpb.MeshEntry{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		decoded.MeshEntry = &w4MeshEntry{Entry: w4NflogFromGo(msg.Entry), ExpiresAt: w4tsFrom(msg.ExpiresAt)}
	case "silence":
		msg := &silencepb.Silence{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		decoded.Silence = w4SilenceFromGo(msg)
	case "mesh_silence":
		msg := &silencepb.MeshSilence{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		decoded.MeshSilence = &w4MeshSilence{Silence: w4SilenceFromGo(msg.Silence), ExpiresAt: w4tsFrom(msg.ExpiresAt)}
	case "full_state":
		msg := &clusterpb.FullState{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		decoded.FullState = w4FullStateFromGo(msg)
	case "alertmanager_update_response":
		msg := &alertmanagerpb.UpdateStateResponse{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		status := int32(msg.Status)
		decoded.UpdateStatus = &status
		decoded.UpdateError = msg.Error
	case "alertmanager_read_response":
		msg := &alertmanagerpb.ReadStateResponse{}
		if err := proto.Unmarshal(data, msg); err != nil {
			resp.Error = err.Error()
			return resp, nil
		}
		status := int32(msg.Status)
		decoded.ReadStatus = &status
		decoded.ReadError = msg.Error
		decoded.ReadState = w4FullStateFromGo(msg.State)
	default:
		return nil, fmt.Errorf("unknown alertmanager kind %q", req.Kind)
	}
	resp.Decoded = decoded
	return resp, nil
}

// Helper used by tests to verify deterministic field ordering of map keys.
func w4SortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
