package transport

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"myrpc/codec"
)

var (
	ErrConnClosed     = errors.New("connection closed")
	ErrRequestTimeout = errors.New("request timeout")
	ErrServerBusy     = errors.New("server is busy, backpressure triggered")
)

const (
	DefaultMaxPendingRequests = 1024
	DefaultWriteBufferSize    = 64 * 1024
	DefaultReadBufferSize     = 64 * 1024
)

type ClientConn struct {
	conn     net.Conn
	codec    codec.Codec
	seqID    uint64
	pending  map[uint64]*call
	mu       sync.Mutex
	closed   bool
	closeCh  chan struct{}
	sendCh   chan *codec.Frame
	wg       sync.WaitGroup
	maxPending int
}

type call struct {
	seqID  uint64
	done   chan *codec.Frame
	err    error
}

func NewClientConn(conn net.Conn, codec codec.Codec, maxPending int) *ClientConn {
	if maxPending <= 0 {
		maxPending = DefaultMaxPendingRequests
	}
	cc := &ClientConn{
		conn:       conn,
		codec:      codec,
		pending:    make(map[uint64]*call),
		closeCh:    make(chan struct{}),
		sendCh:     make(chan *codec.Frame, 128),
		maxPending: maxPending,
	}
	cc.wg.Add(2)
	go cc.readLoop()
	go cc.writeLoop()
	return cc
}

func (cc *ClientConn) nextSeqID() uint64 {
	return atomic.AddUint64(&cc.seqID, 1)
}

func (cc *ClientConn) Call(method string, payload []byte) ([]byte, error) {
	return cc.CallWithTimeout(method, payload, 0)
}

func (cc *ClientConn) CallWithTimeout(method string, payload []byte, timeoutMs int) ([]byte, error) {
	seqID := cc.nextSeqID()

	c := &call{
		seqID: seqID,
		done:  make(chan *codec.Frame, 1),
	}

	cc.mu.Lock()
	if cc.closed {
		cc.mu.Unlock()
		return nil, ErrConnClosed
	}
	if len(cc.pending) >= cc.maxPending {
		cc.mu.Unlock()
		return nil, ErrServerBusy
	}
	cc.pending[seqID] = c
	cc.mu.Unlock()

	frame := &codec.Frame{
		Header: codec.Header{
			Magic:         codec.MagicNumber,
			Version:       codec.ProtocolVersion,
			MsgType:       codec.MsgTypeRequest,
			SeqID:         seqID,
			ServiceMethod: method,
		},
		Payload: payload,
	}

	select {
	case cc.sendCh <- frame:
	case <-cc.closeCh:
		cc.removeCall(seqID)
		return nil, ErrConnClosed
	}

	var resultFrame *codec.Frame
	if timeoutMs > 0 {
		timeout := time.Duration(timeoutMs) * time.Millisecond
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case resultFrame = <-c.done:
		case <-timer.C:
			cc.removeCall(seqID)
			return nil, ErrRequestTimeout
		case <-cc.closeCh:
			return nil, ErrConnClosed
		}
	} else {
		select {
		case resultFrame = <-c.done:
		case <-cc.closeCh:
			return nil, ErrConnClosed
		}
	}

	if c.err != nil {
		return nil, c.err
	}

	if resultFrame.Status != codec.StatusOK {
		return nil, errors.New(string(resultFrame.Payload))
	}

	return resultFrame.Payload, nil
}

func (cc *ClientConn) removeCall(seqID uint64) {
	cc.mu.Lock()
	delete(cc.pending, seqID)
	cc.mu.Unlock()
}

func (cc *ClientConn) readLoop() {
	defer cc.wg.Done()
	defer cc.Close()

	for {
		frame, err := cc.codec.ReadFrame(cc.conn)
		if err != nil {
			return
		}

		if frame.MsgType == codec.MsgTypeHeartbeat {
			continue
		}

		cc.mu.Lock()
		c, ok := cc.pending[frame.SeqID]
		if ok {
			delete(cc.pending, frame.SeqID)
		}
		cc.mu.Unlock()

		if ok {
			select {
			case c.done <- frame:
			default:
			}
		}
	}
}

func (cc *ClientConn) writeLoop() {
	defer cc.wg.Done()
	defer cc.Close()

	for {
		select {
		case <-cc.closeCh:
			return
		case frame := <-cc.sendCh:
			if err := cc.codec.WriteFrame(cc.conn, frame); err != nil {
				return
			}
		}
	}
}

func (cc *ClientConn) Close() error {
	cc.mu.Lock()
	if cc.closed {
		cc.mu.Unlock()
		return nil
	}
	cc.closed = true
	close(cc.closeCh)

	for _, c := range cc.pending {
		c.err = ErrConnClosed
		close(c.done)
	}
	cc.pending = nil
	cc.mu.Unlock()

	err := cc.conn.Close()
	cc.wg.Wait()
	return err
}

func (cc *ClientConn) IsClosed() bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.closed
}
