package codec

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"io"
)

type GobCodec struct{}

func NewGobCodec() *GobCodec {
	return &GobCodec{}
}

func (c *GobCodec) ReadFrame(r io.Reader) (*Frame, error) {
	var magic uint16
	if err := binary.Read(r, binary.BigEndian, &magic); err != nil {
		return nil, err
	}
	if magic != MagicNumber {
		return nil, ErrInvalidMagic
	}

	var version byte
	if err := binary.Read(r, binary.BigEndian, &version); err != nil {
		return nil, err
	}
	if version != ProtocolVersion {
		return nil, ErrUnsupportedVer
	}

	var msgType MessageType
	if err := binary.Read(r, binary.BigEndian, &msgType); err != nil {
		return nil, err
	}

	var seqID uint64
	if err := binary.Read(r, binary.BigEndian, &seqID); err != nil {
		return nil, err
	}

	var methodLen uint16
	if err := binary.Read(r, binary.BigEndian, &methodLen); err != nil {
		return nil, err
	}

	methodBytes := make([]byte, methodLen)
	if _, err := io.ReadFull(r, methodBytes); err != nil {
		return nil, err
	}

	var status StatusCode
	if msgType == MsgTypeResponse {
		if err := binary.Read(r, binary.BigEndian, &status); err != nil {
			return nil, err
		}
	}

	var payloadLen uint32
	if err := binary.Read(r, binary.BigEndian, &payloadLen); err != nil {
		return nil, err
	}

	payload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}

	return &Frame{
		Header: Header{
			Magic:         magic,
			Version:       version,
			MsgType:       msgType,
			SeqID:         seqID,
			ServiceMethod: string(methodBytes),
			Status:        status,
		},
		Payload: payload,
	}, nil
}

func (c *GobCodec) WriteFrame(w io.Writer, frame *Frame) error {
	buf := new(bytes.Buffer)

	if err := binary.Write(buf, binary.BigEndian, frame.Magic); err != nil {
		return err
	}
	if err := binary.Write(buf, binary.BigEndian, frame.Version); err != nil {
		return err
	}
	if err := binary.Write(buf, binary.BigEndian, frame.MsgType); err != nil {
		return err
	}
	if err := binary.Write(buf, binary.BigEndian, frame.SeqID); err != nil {
		return err
	}

	methodBytes := []byte(frame.ServiceMethod)
	if err := binary.Write(buf, binary.BigEndian, uint16(len(methodBytes))); err != nil {
		return err
	}
	if _, err := buf.Write(methodBytes); err != nil {
		return err
	}

	if frame.MsgType == MsgTypeResponse {
		if err := binary.Write(buf, binary.BigEndian, frame.Status); err != nil {
			return err
		}
	}

	if err := binary.Write(buf, binary.BigEndian, uint32(len(frame.Payload))); err != nil {
		return err
	}
	if len(frame.Payload) > 0 {
		if _, err := buf.Write(frame.Payload); err != nil {
			return err
		}
	}

	_, err := w.Write(buf.Bytes())
	return err
}

func (c *GobCodec) Marshal(v interface{}) ([]byte, error) {
	buf := new(bytes.Buffer)
	enc := gob.NewEncoder(buf)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (c *GobCodec) Unmarshal(data []byte, v interface{}) error {
	buf := bytes.NewReader(data)
	dec := gob.NewDecoder(buf)
	return dec.Decode(v)
}
