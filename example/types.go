package example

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
