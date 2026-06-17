package main

import (
	"fmt"
	"log"
	"sync"
	"time"

	"myrpc/client"
	"myrpc/codec"
	"myrpc/server"
)

type HelloService struct{}

func (s *HelloService) SayHello(req *HelloRequest) (*HelloResponse, error) {
	return &HelloResponse{
		Message: fmt.Sprintf("Hello, %s!", req.Name),
	}, nil
}

func (s *HelloService) Add(req *AddRequest) (*AddResponse, error) {
	time.Sleep(10 * time.Millisecond)
	return &AddResponse{
		Result: req.A + req.B,
	}, nil
}

func main() {
	addr := ":0"
	c := codec.NewGobCodec()

	srv := server.NewServer(addr, server.WithCodec(c))

	helloService := &HelloService{}

	srv.RegisterService("HelloService", map[string]server.MethodHandler{
		"SayHello": func(payload []byte, codec codec.Codec) ([]byte, error) {
			req := &HelloRequest{}
			if err := codec.Unmarshal(payload, req); err != nil {
				return nil, err
			}
			resp, err := helloService.SayHello(req)
			if err != nil {
				return nil, err
			}
			return codec.Marshal(resp)
		},
		"Add": func(payload []byte, codec codec.Codec) ([]byte, error) {
			req := &AddRequest{}
			if err := codec.Unmarshal(payload, req); err != nil {
				return nil, err
			}
			resp, err := helloService.Add(req)
			if err != nil {
				return nil, err
			}
			return codec.Marshal(resp)
		},
	})

	if err := srv.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Close()

	log.Printf("Server started on %s", srv.Addr())

	rpcClient := client.NewClient(srv.Addr(), c, 2)
	defer rpcClient.Close()

	stub := rpcClient.NewStub("HelloService")

	fmt.Println("=== Test 1: Simple Call ===")
	helloReq := &HelloRequest{Name: "World"}
	helloResp := &HelloResponse{}
	if err := stub.Call("SayHello", helloReq, helloResp); err != nil {
		log.Fatalf("SayHello failed: %v", err)
	}
	fmt.Printf("SayHello response: %s\n\n", helloResp.Message)

	fmt.Println("=== Test 2: Concurrent Calls (Multiplexing on single connection) ===")
	var wg sync.WaitGroup
	concurrent := 10
	results := make([]int32, concurrent)
	errors := make([]error, concurrent)

	for i := 0; i < concurrent; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := &AddRequest{A: int32(idx), B: int32(idx * 10)}
			resp := &AddResponse{}
			err := stub.Call("Add", req, resp)
			errors[idx] = err
			if err == nil {
				results[idx] = resp.Result
			}
		}(i)
	}
	wg.Wait()

	successCount := 0
	for i := 0; i < concurrent; i++ {
		if errors[i] != nil {
			fmt.Printf("Call %d failed: %v\n", i, errors[i])
		} else {
			fmt.Printf("Call %d: %d + %d = %d\n", i, i, i*10, results[i])
			successCount++
		}
	}
	fmt.Printf("\nSuccess: %d/%d concurrent calls\n\n", successCount, concurrent)

	fmt.Println("=== Test 3: Timeout Handling ===")
	stub.SetTimeout(5 * time.Millisecond)

	addReq := &AddRequest{A: 100, B: 200}
	addResp := &AddResponse{}
	err := stub.Call("Add", addReq, addResp)
	if err != nil {
		fmt.Printf("Timeout test passed - got error as expected: %v\n\n", err)
	} else {
		fmt.Printf("Timeout test failed - no timeout error, got result: %d\n\n", addResp.Result)
	}

	fmt.Println("=== All tests completed ===")
}

type HelloRequest struct {
	Name string
}

type HelloResponse struct {
	Message string
}

type AddRequest struct {
	A int32
	B int32
}

type AddResponse struct {
	Result int32
}
