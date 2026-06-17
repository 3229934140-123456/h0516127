package transport

import (
	"errors"
	"net"
	"sync"

	"myrpc/codec"
)

type HandlerFunc func(method string, payload []byte) ([]byte, error)

type ServerConn struct {
	conn     net.Conn
	codec    codec.Codec
	handler  HandlerFunc
	closed   bool
	closeCh  chan struct{}
	mu       sync.Mutex
	wg       sync.WaitGroup
	sendCh   chan *codec.Frame
	maxConcurrent int
	sem      chan struct{}
	OnClose  func(*ServerConn)
}

func NewServerConn(conn net.Conn, codec codec.Codec, handler HandlerFunc, maxConcurrent int) *ServerConn {
	if maxConcurrent <= 0 {
		maxConcurrent = 64
	}
	sc := &ServerConn{
		conn:          conn,
		codec:         codec,
		handler:       handler,
		closeCh:       make(chan struct{}),
		sendCh:        make(chan *codec.Frame, 128),
		maxConcurrent: maxConcurrent,
		sem:           make(chan struct{}, maxConcurrent),
	}
	sc.wg.Add(2)
	go sc.readLoop()
	go sc.writeLoop()
	return sc
}

func (sc *ServerConn) readLoop() {
	defer sc.wg.Done()
	defer sc.Close()

	for {
		frame, err := sc.codec.ReadFrame(sc.conn)
		if err != nil {
			return
		}

		if frame.MsgType == codec.MsgTypeHeartbeat {
			continue
		}

		if frame.MsgType != codec.MsgTypeRequest {
			continue
		}

		select {
		case sc.sem <- struct{}{}:
		default:
			resp := &codec.Frame{
				Header: codec.Header{
					Magic:         codec.MagicNumber,
					Version:       codec.ProtocolVersion,
					MsgType:       codec.MsgTypeResponse,
					SeqID:         frame.SeqID,
					ServiceMethod: frame.ServiceMethod,
					Status:        codec.StatusError,
				},
				Payload: []byte(ErrServerBusy.Error()),
			}
			select {
			case sc.sendCh <- resp:
			case <-sc.closeCh:
				return
			}
			continue
		}

		go func(reqFrame *codec.Frame) {
			defer func() { <-sc.sem }()

			payload, err := sc.handler(reqFrame.ServiceMethod, reqFrame.Payload)

			resp := &codec.Frame{
				Header: codec.Header{
					Magic:         codec.MagicNumber,
					Version:       codec.ProtocolVersion,
					MsgType:       codec.MsgTypeResponse,
					SeqID:         reqFrame.SeqID,
					ServiceMethod: reqFrame.ServiceMethod,
					Status:        codec.StatusOK,
				},
				Payload: payload,
			}
			if err != nil {
				resp.Status = codec.StatusError
				resp.Payload = []byte(err.Error())
			}

			select {
			case sc.sendCh <- resp:
			case <-sc.closeCh:
			}
		}(frame)
	}
}

func (sc *ServerConn) writeLoop() {
	defer sc.wg.Done()
	defer sc.Close()

	for {
		select {
		case <-sc.closeCh:
			return
		case frame := <-sc.sendCh:
			if err := sc.codec.WriteFrame(sc.conn, frame); err != nil {
				return
			}
		}
	}
}

func (sc *ServerConn) Close() error {
	sc.mu.Lock()
	if sc.closed {
		sc.mu.Unlock()
		return nil
	}
	sc.closed = true
	close(sc.closeCh)
	sc.mu.Unlock()

	err := sc.conn.Close()
	sc.wg.Wait()

	if sc.OnClose != nil {
		sc.OnClose(sc)
	}
	return err
}

func (sc *ServerConn) IsClosed() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.closed
}

var ErrMethodNotFound = errors.New("method not found")
