package grpcstream

import (
	"errors"

	"google.golang.org/grpc/encoding"
)

const codecName = "raw"

// rawCodec transports []byte without a protobuf schema.
type rawCodec struct{}

func (rawCodec) Name() string { return codecName }

func (rawCodec) Marshal(v any) ([]byte, error) {
	b, err := asBytes(v)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), b...), nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	dst, ok := v.(*[]byte)
	if !ok || dst == nil {
		return errors.New("grpcstream: codec expects *[]byte")
	}
	*dst = append([]byte(nil), data...)
	return nil
}

func asBytes(v any) ([]byte, error) {
	switch m := v.(type) {
	case *[]byte:
		if m == nil {
			return nil, nil
		}
		return *m, nil
	case []byte:
		return m, nil
	default:
		return nil, errors.New("grpcstream: codec expects *[]byte")
	}
}

func init() {
	encoding.RegisterCodec(rawCodec{})
}
