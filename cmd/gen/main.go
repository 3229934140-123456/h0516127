package main

import (
	"fmt"
	"log"

	"myrpc/idl"
)

func main() {
	file := idl.NewFile("api")

	file.Structs = append(file.Structs, &idl.Struct{
		Name: "HelloRequest",
		Fields: []*idl.Field{
			{Name: "Name", Type: idl.BasicType("string"), Tag: "gob:\"name\""},
		},
	})

	file.Structs = append(file.Structs, &idl.Struct{
		Name: "HelloResponse",
		Fields: []*idl.Field{
			{Name: "Message", Type: idl.BasicType("string"), Tag: "gob:\"message\""},
		},
	})

	file.Structs = append(file.Structs, &idl.Struct{
		Name: "AddRequest",
		Fields: []*idl.Field{
			{Name: "A", Type: idl.BasicType("int32"), Tag: "gob:\"a\""},
			{Name: "B", Type: idl.BasicType("int32"), Tag: "gob:\"b\""},
		},
	})

	file.Structs = append(file.Structs, &idl.Struct{
		Name: "AddResponse",
		Fields: []*idl.Field{
			{Name: "Result", Type: idl.BasicType("int32"), Tag: "gob:\"result\""},
		},
	})

	file.Services = append(file.Services, &idl.Service{
		Name: "HelloService",
		Methods: []*idl.Method{
			{
				Name:   "SayHello",
				Input:  idl.StructType("HelloRequest", "api", false),
				Output: idl.StructType("HelloResponse", "api", false),
			},
			{
				Name:   "Add",
				Input:  idl.StructType("AddRequest", "api", false),
				Output: idl.StructType("AddResponse", "api", false),
			},
		},
	})

	gen := idl.NewGenerator(file)

	typesCode, err := gen.GenerateTypes()
	if err != nil {
		log.Fatalf("Generate types failed: %v", err)
	}
	fmt.Println("=== Generated Types ===")
	fmt.Println(typesCode)

	clientCode, err := gen.GenerateClient()
	if err != nil {
		log.Fatalf("Generate client failed: %v", err)
	}
	fmt.Println("=== Generated Client ===")
	fmt.Println(clientCode)

	serverCode, err := gen.GenerateServer()
	if err != nil {
		log.Fatalf("Generate server failed: %v", err)
	}
	fmt.Println("=== Generated Server ===")
	fmt.Println(serverCode)
}
