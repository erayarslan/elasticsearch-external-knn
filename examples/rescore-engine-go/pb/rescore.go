// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

package pb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

const (
	// ServiceName is the canonical gRPC service name from proto/externalknn/rescore/v1/rescore.proto.
	ServiceName = "externalknn.rescore.v1.RescoreEngine"
	// RescoreFullMethodName is the unary gRPC method path.
	RescoreFullMethodName = "/externalknn.rescore.v1.RescoreEngine/Rescore"
)

// ParamKind identifies the active oneof scalar kind in ParamValue.
type ParamKind int

const (
	ParamKindNone ParamKind = iota
	ParamKindString
	ParamKindInt64
	ParamKindDouble
	ParamKindBool
)

// ParamValue mirrors externalknn.rescore.v1.ParamValue.
type ParamValue struct {
	Kind        ParamKind
	StringValue string
	Int64Value  int64
	DoubleValue float64
	BoolValue   bool
}

// RescoreRequest mirrors externalknn.rescore.v1.RescoreRequest.
type RescoreRequest struct {
	QueryVector []float32
	Ids         []int64
	DocScores   []float32
	Params      map[string]ParamValue
}

// RescoreResponse mirrors externalknn.rescore.v1.RescoreResponse.
type RescoreResponse struct {
	Scores         []float32
	MissingIndices []int32
	Partial        bool
	Warning        string
	EngineTookUs   int64
}

// RescoreEngineServer is the server API for externalknn.rescore.v1.RescoreEngine.
type RescoreEngineServer interface {
	Rescore(context.Context, *RescoreRequest) (*RescoreResponse, error)
}

// RegisterRescoreEngineServer registers the RescoreEngine implementation on a standard grpc.Server.
func RegisterRescoreEngineServer(s grpc.ServiceRegistrar, srv RescoreEngineServer) {
	s.RegisterService(&RescoreEngineServiceDesc, srv)
}

func rescoreHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(RescoreRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RescoreEngineServer).Rescore(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RescoreFullMethodName,
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(RescoreEngineServer).Rescore(ctx, req.(*RescoreRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// RescoreEngineServiceDesc describes the unary gRPC service for google.golang.org/grpc.
var RescoreEngineServiceDesc = grpc.ServiceDesc{
	ServiceName: ServiceName,
	HandlerType: (*RescoreEngineServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Rescore",
			Handler:    rescoreHandler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "externalknn/rescore/v1/rescore.proto",
}

// RescoreEngineClient is a unary gRPC client for externalknn.rescore.v1.RescoreEngine.
type RescoreEngineClient struct {
	cc grpc.ClientConnInterface
}

func NewRescoreEngineClient(cc grpc.ClientConnInterface) *RescoreEngineClient {
	return &RescoreEngineClient{cc: cc}
}

func (c *RescoreEngineClient) Rescore(ctx context.Context, in *RescoreRequest, opts ...grpc.CallOption) (*RescoreResponse, error) {
	out := new(RescoreResponse)
	callOpts := make([]grpc.CallOption, 0, len(opts)+1)
	callOpts = append(callOpts, grpc.ForceCodecV2(FastProtoCodec()))
	callOpts = append(callOpts, opts...)
	if err := c.cc.Invoke(ctx, RescoreFullMethodName, in, out, callOpts...); err != nil {
		return nil, err
	}
	return out, nil
}

// FastProtoCodec returns a zero-reflection protowire CodecV2 for RescoreRequest/RescoreResponse
// (with standard proto.Message fallback for grpc.health.v1.Health) without mutating the process-wide
// default gRPC "proto" codec registration.
func FastProtoCodec() encoding.CodecV2 {
	return fastProtoCodec{}
}

type fastProtoCodec struct{}

func (fastProtoCodec) Name() string { return "proto" }

func (fastProtoCodec) Marshal(v any) (mem.BufferSlice, error) {
	switch m := v.(type) {
	case *RescoreRequest:
		b := MarshalRequest(m)
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	case *RescoreResponse:
		b := MarshalResponse(m)
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	default:
		pm := asProtoV2(v)
		if pm == nil {
			return nil, fmt.Errorf("proto: failed to marshal unsupported message type %T", v)
		}
		b, err := proto.Marshal(pm)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}
}

func (fastProtoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	raw := data.Materialize()
	switch m := v.(type) {
	case *RescoreRequest:
		return UnmarshalRequest(raw, m)
	case *RescoreResponse:
		return UnmarshalResponse(raw, m)
	default:
		pm := asProtoV2(v)
		if pm == nil {
			return fmt.Errorf("proto: failed to unmarshal unsupported message type %T", v)
		}
		return proto.Unmarshal(raw, pm)
	}
}

func asProtoV2(v any) proto.Message {
	switch m := v.(type) {
	case proto.Message:
		return m
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(m)
	default:
		return nil
	}
}

// MarshalRequest encodes RescoreRequest in canonical Proto3 packed wire format.
func MarshalRequest(req *RescoreRequest) []byte {
	est := 16 + len(req.QueryVector)*4 + len(req.Ids)*6 + len(req.DocScores)*4 + len(req.Params)*32
	b := make([]byte, 0, est)
	if len(req.QueryVector) > 0 {
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(len(req.QueryVector)*4))
		for _, v := range req.QueryVector {
			b = protowire.AppendFixed32(b, math.Float32bits(v))
		}
	}
	if len(req.Ids) > 0 {
		packedLen := 0
		for _, id := range req.Ids {
			packedLen += protowire.SizeVarint(uint64(id))
		}
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(packedLen))
		for _, id := range req.Ids {
			b = protowire.AppendVarint(b, uint64(id))
		}
	}
	if len(req.DocScores) > 0 {
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(len(req.DocScores)*4))
		for _, s := range req.DocScores {
			b = protowire.AppendFixed32(b, math.Float32bits(s))
		}
	}
	for k, pv := range req.Params {
		valBytes := marshalParamValue(pv)
		entryLen := protowire.SizeTag(1) + protowire.SizeBytes(len(k)) +
			protowire.SizeTag(2) + protowire.SizeBytes(len(valBytes))
		b = protowire.AppendTag(b, 4, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(entryLen))
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, k)
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendBytes(b, valBytes)
	}
	return b
}

func marshalParamValue(pv ParamValue) []byte {
	var b []byte
	switch pv.Kind {
	case ParamKindString:
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, pv.StringValue)
	case ParamKindInt64:
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(pv.Int64Value))
	case ParamKindDouble:
		b = protowire.AppendTag(b, 3, protowire.Fixed64Type)
		b = protowire.AppendFixed64(b, math.Float64bits(pv.DoubleValue))
	case ParamKindBool:
		b = protowire.AppendTag(b, 4, protowire.VarintType)
		b = protowire.AppendVarint(b, protowire.EncodeBool(pv.BoolValue))
	}
	return b
}

const (
	maxDecodedVectorDims = 65536
	maxDecodedBatchSize  = 100000
	maxDecodedParams     = 256
)

func growFloat32Slice(s []float32, extra int) []float32 {
	needed := len(s) + extra
	if cap(s) >= needed {
		return s[:needed]
	}
	newCap := cap(s) * 2
	if newCap < needed {
		newCap = needed
	}
	next := make([]float32, needed, newCap)
	copy(next, s)
	return next
}

// UnmarshalRequest decodes canonical Proto3 (packed or unpacked) RescoreRequest bytes.
func UnmarshalRequest(b []byte, out *RescoreRequest) error {
	*out = RescoreRequest{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1: // query_vector
			if typ == protowire.BytesType {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				if len(sub)&3 != 0 {
					return errors.New("invalid packed query_vector length")
				}
				b = b[m:]
				cnt := len(sub) >> 2
				base := len(out.QueryVector)
				if base+cnt > maxDecodedVectorDims {
					return fmt.Errorf("query_vector length %d exceeds max %d", base+cnt, maxDecodedVectorDims)
				}
				out.QueryVector = growFloat32Slice(out.QueryVector, cnt)
				dst := out.QueryVector[base:]
				for i := 0; i < cnt; i++ {
					off := i << 2
					dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(sub[off : off+4]))
				}
			} else if typ == protowire.Fixed32Type {
				v, m := protowire.ConsumeFixed32(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				if len(out.QueryVector) >= maxDecodedVectorDims {
					return fmt.Errorf("query_vector length exceeds max %d", maxDecodedVectorDims)
				}
				out.QueryVector = append(out.QueryVector, math.Float32frombits(v))
			} else {
				return fmt.Errorf("unexpected wire type %d for query_vector", typ)
			}
		case 2: // ids
			if typ == protowire.BytesType {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				if out.Ids == nil {
					est := len(sub)/2 + 8
					if est > maxDecodedBatchSize {
						est = maxDecodedBatchSize
					}
					out.Ids = make([]int64, 0, est)
				}
				for len(sub) > 0 {
					if len(out.Ids) >= maxDecodedBatchSize {
						return fmt.Errorf("ids length exceeds max %d", maxDecodedBatchSize)
					}
					b0 := sub[0]
					if b0 < 0x80 {
						out.Ids = append(out.Ids, int64(b0))
						sub = sub[1:]
						continue
					}
					if len(sub) >= 2 && sub[1] < 0x80 {
						out.Ids = append(out.Ids, int64(uint64(b0&0x7f)|uint64(sub[1])<<7))
						sub = sub[2:]
						continue
					}
					if len(sub) >= 3 && sub[2] < 0x80 {
						out.Ids = append(out.Ids, int64(uint64(b0&0x7f)|uint64(sub[1]&0x7f)<<7|uint64(sub[2])<<14))
						sub = sub[3:]
						continue
					}
					v, k := protowire.ConsumeVarint(sub)
					if k < 0 {
						return protowire.ParseError(k)
					}
					sub = sub[k:]
					out.Ids = append(out.Ids, int64(v))
				}
			} else if typ == protowire.VarintType {
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				if len(out.Ids) >= maxDecodedBatchSize {
					return fmt.Errorf("ids length exceeds max %d", maxDecodedBatchSize)
				}
				out.Ids = append(out.Ids, int64(v))
			} else {
				return fmt.Errorf("unexpected wire type %d for ids", typ)
			}
		case 3: // doc_scores
			if typ == protowire.BytesType {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				if len(sub)&3 != 0 {
					return errors.New("invalid packed doc_scores length")
				}
				b = b[m:]
				cnt := len(sub) >> 2
				base := len(out.DocScores)
				if base+cnt > maxDecodedBatchSize {
					return fmt.Errorf("doc_scores length %d exceeds max %d", base+cnt, maxDecodedBatchSize)
				}
				out.DocScores = growFloat32Slice(out.DocScores, cnt)
				dst := out.DocScores[base:]
				for i := 0; i < cnt; i++ {
					off := i << 2
					dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(sub[off : off+4]))
				}
			} else if typ == protowire.Fixed32Type {
				v, m := protowire.ConsumeFixed32(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				if len(out.DocScores) >= maxDecodedBatchSize {
					return fmt.Errorf("doc_scores length exceeds max %d", maxDecodedBatchSize)
				}
				out.DocScores = append(out.DocScores, math.Float32frombits(v))
			} else {
				return fmt.Errorf("unexpected wire type %d for doc_scores", typ)
			}
		case 4: // params map entry
			if typ != protowire.BytesType {
				return fmt.Errorf("unexpected wire type %d for params", typ)
			}
			sub, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			k, pv, err := unmarshalParamEntry(sub)
			if err != nil {
				return err
			}
			if out.Params == nil {
				out.Params = make(map[string]ParamValue, 8)
			}
			if _, exists := out.Params[k]; !exists && len(out.Params) >= maxDecodedParams {
				return fmt.Errorf("params count exceeds max %d", maxDecodedParams)
			}
			out.Params[k] = pv
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

func unmarshalParamEntry(b []byte) (string, ParamValue, error) {
	var key string
	var pv ParamValue
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", pv, protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.BytesType {
				return "", pv, fmt.Errorf("unexpected wire type %d for param key", typ)
			}
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return "", pv, protowire.ParseError(m)
			}
			b = b[m:]
			key = s
		case 2:
			if typ != protowire.BytesType {
				return "", pv, fmt.Errorf("unexpected wire type %d for param value", typ)
			}
			sub, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return "", pv, protowire.ParseError(m)
			}
			b = b[m:]
			parsed, err := unmarshalParamValue(sub)
			if err != nil {
				return "", pv, err
			}
			pv = parsed
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return "", pv, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return key, pv, nil
}

func unmarshalParamValue(b []byte) (ParamValue, error) {
	var pv ParamValue
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return pv, protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.BytesType {
				return pv, fmt.Errorf("unexpected wire type %d for ParamValue.string_value", typ)
			}
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return pv, protowire.ParseError(m)
			}
			b = b[m:]
			pv = ParamValue{Kind: ParamKindString, StringValue: s}
		case 2:
			if typ != protowire.VarintType {
				return pv, fmt.Errorf("unexpected wire type %d for ParamValue.int64_value", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return pv, protowire.ParseError(m)
			}
			b = b[m:]
			pv = ParamValue{Kind: ParamKindInt64, Int64Value: int64(v)}
		case 3:
			if typ != protowire.Fixed64Type {
				return pv, fmt.Errorf("unexpected wire type %d for ParamValue.double_value", typ)
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return pv, protowire.ParseError(m)
			}
			b = b[m:]
			pv = ParamValue{Kind: ParamKindDouble, DoubleValue: math.Float64frombits(v)}
		case 4:
			if typ != protowire.VarintType {
				return pv, fmt.Errorf("unexpected wire type %d for ParamValue.bool_value", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return pv, protowire.ParseError(m)
			}
			b = b[m:]
			pv = ParamValue{Kind: ParamKindBool, BoolValue: v != 0}
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return pv, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return pv, nil
}

// MarshalResponse encodes RescoreResponse in canonical Proto3 packed wire format.
func MarshalResponse(resp *RescoreResponse) []byte {
	est := 24 + len(resp.Scores)*4 + len(resp.MissingIndices)*3 + len(resp.Warning)
	b := make([]byte, 0, est)
	if len(resp.Scores) > 0 {
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(len(resp.Scores)*4))
		start := len(b)
		b = b[:start+len(resp.Scores)*4]
		for i, s := range resp.Scores {
			binary.LittleEndian.PutUint32(b[start+i*4:start+i*4+4], math.Float32bits(s))
		}
	}
	if len(resp.MissingIndices) > 0 {
		packedLen := 0
		for _, idx := range resp.MissingIndices {
			packedLen += protowire.SizeVarint(uint64(idx))
		}
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(packedLen))
		for _, idx := range resp.MissingIndices {
			b = protowire.AppendVarint(b, uint64(idx))
		}
	}
	if resp.Partial {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, 1)
	}
	if resp.Warning != "" {
		b = protowire.AppendTag(b, 4, protowire.BytesType)
		b = protowire.AppendString(b, resp.Warning)
	}
	if resp.EngineTookUs > 0 {
		b = protowire.AppendTag(b, 5, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(resp.EngineTookUs))
	}
	return b
}

// UnmarshalResponse decodes canonical Proto3 RescoreResponse bytes.
func UnmarshalResponse(b []byte, out *RescoreResponse) error {
	*out = RescoreResponse{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ == protowire.BytesType {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				if len(sub)%4 != 0 {
					return errors.New("invalid packed scores length")
				}
				b = b[m:]
				for i := 0; i < len(sub); i += 4 {
					out.Scores = append(out.Scores, math.Float32frombits(binary.LittleEndian.Uint32(sub[i:i+4])))
				}
			} else if typ == protowire.Fixed32Type {
				v, m := protowire.ConsumeFixed32(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				out.Scores = append(out.Scores, math.Float32frombits(v))
			} else {
				return fmt.Errorf("unexpected wire type %d for scores", typ)
			}
		case 2:
			if typ == protowire.BytesType {
				sub, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				for len(sub) > 0 {
					v, k := protowire.ConsumeVarint(sub)
					if k < 0 {
						return protowire.ParseError(k)
					}
					sub = sub[k:]
					out.MissingIndices = append(out.MissingIndices, int32(v))
				}
			} else if typ == protowire.VarintType {
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return protowire.ParseError(m)
				}
				b = b[m:]
				out.MissingIndices = append(out.MissingIndices, int32(v))
			} else {
				return fmt.Errorf("unexpected wire type %d for missing_indices", typ)
			}
		case 3:
			if typ != protowire.VarintType {
				return fmt.Errorf("unexpected wire type %d for partial", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			out.Partial = v != 0
		case 4:
			if typ != protowire.BytesType {
				return fmt.Errorf("unexpected wire type %d for warning", typ)
			}
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			out.Warning = s
		case 5:
			if typ != protowire.VarintType {
				return fmt.Errorf("unexpected wire type %d for engine_took_us", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
			out.EngineTookUs = int64(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}
