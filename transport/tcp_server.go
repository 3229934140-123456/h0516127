package transport

import (
	"net"
	"sync"

	"myrpc/codec"
)

type TcpServer struct {
	addr       string
	codec      codec.Codec
	handler    HandlerFunc
	listener   net.Listener
	conns      map[*ServerConn]struct{}
	mu         sync.Mutex
	closed     bool
	closeCh    chan struct{}
	maxConn    int
	maxConcurrentPerConn int
}

func NewTcpServer(addr string, codec codec.Codec, handler HandlerFunc, maxConn int, maxConcurrentPerConn int) *TcpServer {
	if maxConn <= 0 {
		maxConn = 1024
	}
	if maxConcurrentPerConn <= 0 {
		maxConcurrentPerConn = 64
	}
	return &TcpServer{
		addr:                 addr,
		codec:                codec,
		handler:              handler,
		conns:                make(map[*ServerConn]struct{}),
		closeCh:              make(chan struct{}),
		maxConn:              maxConn,
		maxConcurrentPerConn: maxConcurrentPerConn,
	}
}

func (s *TcpServer) Start() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = listener

	go s.acceptLoop()
	return nil
}

func (s *TcpServer) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.closeCh:
				return
			default:
				continue
			}
		}

		s.mu.Lock()
		if s.closed || len(s.conns) >= s.maxConn {
			s.mu.Unlock()
			conn.Close()
			continue
		}

		sc := NewServerConn(conn, s.codec, s.handler, s.maxConcurrentPerConn)
		sc.OnClose = s.onConnClose
		s.conns[sc] = struct{}{}
		s.mu.Unlock()
	}
}

func (s *TcpServer) onConnClose(sc *ServerConn) {
	s.mu.Lock()
	delete(s.conns, sc)
	s.mu.Unlock()
}

func (s *TcpServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.closeCh)

	for sc := range s.conns {
		sc.Close()
	}
	s.conns = nil
	s.mu.Unlock()

	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

func (s *TcpServer) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}
