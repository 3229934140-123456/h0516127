package transport

import (
	"net"
	"sync"
	"time"

	"myrpc/codec"
)

type ConnPool struct {
	addr       string
	codec      codec.Codec
	maxConns   int
	maxPending int
	conns      []*ClientConn
	mu         sync.Mutex
	nextIdx    int
}

func NewConnPool(addr string, codec codec.Codec, maxConns int, maxPending int) *ConnPool {
	if maxConns <= 0 {
		maxConns = 4
	}
	if maxPending <= 0 {
		maxPending = DefaultMaxPendingRequests
	}
	return &ConnPool{
		addr:       addr,
		codec:      codec,
		maxConns:   maxConns,
		maxPending: maxPending,
	}
}

func (p *ConnPool) getConn() (*ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for i := 0; i < len(p.conns); i++ {
		idx := (p.nextIdx + i) % len(p.conns)
		conn := p.conns[idx]
		if !conn.IsClosed() {
			p.nextIdx = (idx + 1) % len(p.conns)
			return conn, nil
		}
	}

	if len(p.conns) < p.maxConns {
		conn, err := p.dial()
		if err != nil {
			return nil, err
		}
		p.conns = append(p.conns, conn)
		p.nextIdx = len(p.conns) % p.maxConns
		return conn, nil
	}

	activeConns := make([]*ClientConn, 0, p.maxConns)
	for _, c := range p.conns {
		if !c.IsClosed() {
			activeConns = append(activeConns, c)
		}
	}
	p.conns = activeConns

	if len(p.conns) > 0 {
		idx := p.nextIdx % len(p.conns)
		conn := p.conns[idx]
		p.nextIdx = (idx + 1) % len(p.conns)
		return conn, nil
	}

	conn, err := p.dial()
	if err != nil {
		return nil, err
	}
	p.conns = append(p.conns, conn)
	p.nextIdx = 1
	return conn, nil
}

func (p *ConnPool) dial() (*ClientConn, error) {
	conn, err := net.DialTimeout("tcp", p.addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return NewClientConn(conn, p.codec, p.maxPending), nil
}

func (p *ConnPool) Call(method string, payload []byte) ([]byte, error) {
	conn, err := p.getConn()
	if err != nil {
		return nil, err
	}
	return conn.Call(method, payload)
}

func (p *ConnPool) CallWithTimeout(method string, payload []byte, timeoutMs int) ([]byte, error) {
	conn, err := p.getConn()
	if err != nil {
		return nil, err
	}
	return conn.CallWithTimeout(method, payload, timeoutMs)
}

func (p *ConnPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	for _, conn := range p.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	p.conns = nil
	return firstErr
}
