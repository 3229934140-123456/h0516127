package server

import (
	"errors"
	"sync"

	"myrpc/codec"
	"myrpc/transport"
)

var (
	ErrServiceNotFound = errors.New("service not found")
	ErrMethodNotFound  = errors.New("method not found")
)

type MethodHandler func(payload []byte, codec codec.Codec) ([]byte, error)

type ServiceRegistry struct {
	services map[string]map[string]MethodHandler
	mu       sync.RWMutex
}

func NewServiceRegistry() *ServiceRegistry {
	return &ServiceRegistry{
		services: make(map[string]map[string]MethodHandler),
	}
}

func (r *ServiceRegistry) RegisterService(serviceName string, methods map[string]MethodHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.services[serviceName] = methods
}

func (r *ServiceRegistry) RegisterMethod(serviceName, methodName string, handler MethodHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.services[serviceName]; !ok {
		r.services[serviceName] = make(map[string]MethodHandler)
	}
	r.services[serviceName][methodName] = handler
}

func (r *ServiceRegistry) Dispatch(serviceMethod string, payload []byte, c codec.Codec) ([]byte, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	idx := -1
	for i := 0; i < len(serviceMethod); i++ {
		if serviceMethod[i] == '.' {
			idx = i
			break
		}
	}

	if idx == -1 {
		return nil, ErrMethodNotFound
	}

	serviceName := serviceMethod[:idx]
	methodName := serviceMethod[idx+1:]

	service, ok := r.services[serviceName]
	if !ok {
		return nil, ErrServiceNotFound
	}

	handler, ok := service[methodName]
	if !ok {
		return nil, ErrMethodNotFound
	}

	return handler(payload, c)
}

type Server struct {
	registry *ServiceRegistry
	codec    codec.Codec
	server   *transport.TcpServer
	addr     string
}

type ServerOption func(*Server)

func WithCodec(c codec.Codec) ServerOption {
	return func(s *Server) {
		s.codec = c
	}
}

func WithMaxConns(max int) ServerOption {
	return func(s *Server) {
	}
}

func NewServer(addr string, opts ...ServerOption) *Server {
	s := &Server{
		addr:     addr,
		registry: NewServiceRegistry(),
		codec:    codec.NewGobCodec(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Server) RegisterService(serviceName string, methods map[string]MethodHandler) {
	s.registry.RegisterService(serviceName, methods)
}

func (s *Server) RegisterMethod(serviceName, methodName string, handler MethodHandler) {
	s.registry.RegisterMethod(serviceName, methodName, handler)
}

func (s *Server) Start() error {
	handler := func(method string, payload []byte) ([]byte, error) {
		return s.registry.Dispatch(method, payload, s.codec)
	}

	s.server = transport.NewTcpServer(s.addr, s.codec, handler, 1024, 64)
	return s.server.Start()
}

func (s *Server) Close() error {
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}

func (s *Server) Addr() string {
	if s.server != nil {
		return s.server.Addr()
	}
	return s.addr
}
