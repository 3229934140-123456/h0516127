package client

import (
	"context"
	"errors"
	"time"

	"myrpc/codec"
	"myrpc/transport"
)

var (
	ErrTimeout = errors.New("rpc call timeout")
)

type Stub struct {
	serviceName string
	pool        *transport.ConnPool
	codec       codec.Codec
	timeout     time.Duration
}

func NewStub(serviceName string, pool *transport.ConnPool, c codec.Codec) *Stub {
	return &Stub{
		serviceName: serviceName,
		pool:        pool,
		codec:       c,
		timeout:     30 * time.Second,
	}
}

func (s *Stub) SetTimeout(timeout time.Duration) {
	s.timeout = timeout
}

func (s *Stub) Call(method string, req, resp interface{}) error {
	methodFull := s.serviceName + "." + method

	payload, err := s.codec.Marshal(req)
	if err != nil {
		return err
	}

	timeoutMs := int(s.timeout / time.Millisecond)
	result, err := s.pool.CallWithTimeout(methodFull, payload, timeoutMs)
	if err != nil {
		return err
	}

	if err := s.codec.Unmarshal(result, resp); err != nil {
		return err
	}

	return nil
}

func (s *Stub) CallWithContext(ctx context.Context, method string, req, resp interface{}) error {
	methodFull := s.serviceName + "." + method

	payload, err := s.codec.Marshal(req)
	if err != nil {
		return err
	}

	done := make(chan struct{})
	var callErr error
	var result []byte

	go func() {
		defer close(done)
		result, callErr = s.pool.Call(methodFull, payload)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		if callErr != nil {
			return callErr
		}
		if err := s.codec.Unmarshal(result, resp); err != nil {
			return err
		}
		return nil
	}
}

type Client struct {
	pool  *transport.ConnPool
	codec codec.Codec
}

func NewClient(addr string, c codec.Codec, maxConns int) *Client {
	if c == nil {
		c = codec.NewGobCodec()
	}
	if maxConns <= 0 {
		maxConns = 4
	}
	pool := transport.NewConnPool(addr, c, maxConns, transport.DefaultMaxPendingRequests)
	return &Client{
		pool:  pool,
		codec: c,
	}
}

func (c *Client) NewStub(serviceName string) *Stub {
	return NewStub(serviceName, c.pool, c.codec)
}

func (c *Client) Close() error {
	return c.pool.Close()
}
