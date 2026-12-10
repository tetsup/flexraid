package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type entry struct {
	Package string `json:"package"`
	Name    string `json:"name"`
}

type catalog struct {
	Inventory []entry `json:"inventory"`
}

var packages = []string{"pkg"}

func main() {
	entries, err := inventory()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(struct {
		Catalog catalog `json:"catalog"`
	}{Catalog: catalog{Inventory: entries}}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func inventory() ([]entry, error) {
	found := map[string]entry{}
	for _, root := range packages {
		err := filepath.Walk(root, func(path string, info os.FileInfo, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			for _, declaration := range file.Decls {
				switch declaration := declaration.(type) {
				case *ast.FuncDecl:
					if !declaration.Name.IsExported() || !exportedReceiver(declaration.Recv) {
						continue
					}
					name := declaration.Name.Name
					if declaration.Recv != nil {
						name = receiverName(declaration.Recv) + "." + name
					}
					add(found, filepath.Dir(path), name)
				case *ast.GenDecl:
					for _, spec := range declaration.Specs {
						typeSpec, ok := spec.(*ast.TypeSpec)
						if !ok || !typeSpec.Name.IsExported() {
							continue
						}
						interfaceType, ok := typeSpec.Type.(*ast.InterfaceType)
						if !ok {
							continue
						}
						for _, method := range interfaceType.Methods.List {
							for _, name := range method.Names {
								if name.IsExported() {
									add(found, filepath.Dir(path), typeSpec.Name.Name+"."+name.Name)
								}
							}
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", root, err)
		}
	}
	entries := make([]entry, 0, len(found))
	for _, item := range found {
		entries = append(entries, item)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Package != entries[j].Package {
			return entries[i].Package < entries[j].Package
		}
		return entries[i].Name < entries[j].Name
	})
	return entries, nil
}

func add(found map[string]entry, pkg, name string) {
	found[pkg+"\x00"+name] = entry{Package: pkg, Name: name}
}

func receiverName(receiver *ast.FieldList) string {
	typeExpr := receiver.List[0].Type
	if pointer, ok := typeExpr.(*ast.StarExpr); ok {
		typeExpr = pointer.X
	}
	if ident, ok := typeExpr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

func exportedReceiver(receiver *ast.FieldList) bool {
	return receiver == nil || ast.IsExported(receiverName(receiver))
}
