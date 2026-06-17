package idl

import (
	"fmt"
	"strings"
)

type TypeKind int

const (
	TypeBasic TypeKind = iota
	TypeStruct
	TypeSlice
	TypeMap
	TypePointer
)

type Type struct {
	Kind     TypeKind
	Name     string
	Package  string
	Elem     *Type
	Key      *Type
	IsImport bool
}

type Field struct {
	Name string
	Type *Type
	Tag  string
}

type Struct struct {
	Name   string
	Fields []*Field
}

type Method struct {
	Name     string
	Input    *Type
	Output   *Type
	Comment  string
}

type Service struct {
	Name    string
	Methods []*Method
	Comment string
}

type File struct {
	Package string
	Imports []string
	Structs []*Struct
	Services []*Service
}

func NewFile(pkg string) *File {
	return &File{
		Package: pkg,
	}
}

func (f *File) AddImport(pkg string) {
	for _, imp := range f.Imports {
		if imp == pkg {
			return
		}
	}
	f.Imports = append(f.Imports, pkg)
}

func (f *File) AddStruct(s *Struct) {
	f.Structs = append(f.Structs, s)
}

func (f *File) AddService(s *Service) {
	f.Services = append(f.Services, s)
}

func (t *Type) String() string {
	switch t.Kind {
	case TypeBasic:
		if t.IsImport {
			return t.Package + "." + t.Name
		}
		return t.Name
	case TypeStruct:
		if t.IsImport {
			return t.Package + "." + t.Name
		}
		return t.Name
	case TypeSlice:
		return "[]" + t.Elem.String()
	case TypeMap:
		return "map[" + t.Key.String() + "]" + t.Elem.String()
	case TypePointer:
		return "*" + t.Elem.String()
	}
	return t.Name
}

func BasicType(name string) *Type {
	return &Type{Kind: TypeBasic, Name: name}
}

func StructType(name string, pkg string, isImport bool) *Type {
	return &Type{Kind: TypeStruct, Name: name, Package: pkg, IsImport: isImport}
}

func SliceType(elem *Type) *Type {
	return &Type{Kind: TypeSlice, Elem: elem}
}

func MapType(key, elem *Type) *Type {
	return &Type{Kind: TypeMap, Key: key, Elem: elem}
}

func PointerType(elem *Type) *Type {
	return &Type{Kind: TypePointer, Elem: elem}
}

func ServiceMethod(service, method string) string {
	return fmt.Sprintf("%s.%s", service, method)
}

func ParseServiceMethod(fullName string) (string, string, error) {
	parts := strings.SplitN(fullName, ".", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid service method: %s", fullName)
	}
	return parts[0], parts[1], nil
}
