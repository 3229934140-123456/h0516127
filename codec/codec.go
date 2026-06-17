package codec

import (
	"errors"
	"io"
)

var (
	ErrInvalidMagic   = errors.New("invalid magic number")
	ErrUnsupportedVer = errors.New("unsupported protocol version")
	ErrShortBuffer    = errors.New("short buffer")
)

const (
	MagicNumber   uint16 = 0xCAFE
	ProtocolVersion byte  = 0x01
)

type MessageType byte

const (
	MsgTypeRequest  MessageType = 0x01
	MsgTypeResponse MessageType = 0x02
	MsgTypeHeartbeat MessageType = 0x03
)

type StatusCode byte

const (
	StatusOK        StatusCode = 0x00
	StatusError     StatusCode = 0x01
	StatusNotFound  StatusCode = 0x02
	StatusTimeout   StatusCode = 0x03
)

type Header struct {
	Magic         uint16
	Version       byte
	MsgType       MessageType
	SeqID         uint64
	ServiceMethod string
	Status        StatusCode
}

type Frame struct {
	Header
	Payload []byte
}

type Codec interface {
	ReadFrame(r io.Reader) (*Frame, error)
	WriteFrame(w io.Writer, frame *Frame) error
	Marshal(v interface{}) ([]byte, error)
	Unmarshal(data []byte, v interface{}) error
}
