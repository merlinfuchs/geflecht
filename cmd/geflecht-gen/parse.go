package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
)

type ParsedMethod struct {
	Name       string
	InputType  string
	OutputType string
}

func parseInterface(dir, interfaceName string) ([]ParsedMethod, string, error) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, nil, 0)
	if err != nil {
		return nil, "", fmt.Errorf("parse dir: %w", err)
	}

	for pkgName, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				genDecl, ok := decl.(*ast.GenDecl)
				if !ok || genDecl.Tok != token.TYPE {
					continue
				}
				for _, spec := range genDecl.Specs {
					typeSpec, ok := spec.(*ast.TypeSpec)
					if !ok || typeSpec.Name.Name != interfaceName {
						continue
					}
					iface, ok := typeSpec.Type.(*ast.InterfaceType)
					if !ok {
						return nil, "", fmt.Errorf("%s is not an interface", interfaceName)
					}
					methods, err := parseMethods(iface)
					if err != nil {
						return nil, "", err
					}
					return methods, pkgName, nil
				}
			}
		}
	}
	return nil, "", fmt.Errorf("interface %s not found", interfaceName)
}

func parseMethods(iface *ast.InterfaceType) ([]ParsedMethod, error) {
	var methods []ParsedMethod
	for _, field := range iface.Methods.List {
		funcType, ok := field.Type.(*ast.FuncType)
		if !ok {
			return nil, fmt.Errorf("embedded interfaces not supported")
		}
		name := field.Names[0].Name
		method, err := parseMethod(name, funcType)
		if err != nil {
			return nil, fmt.Errorf("method %s: %w", name, err)
		}
		methods = append(methods, method)
	}
	return methods, nil
}

func parseMethod(name string, ft *ast.FuncType) (ParsedMethod, error) {
	params := ft.Params.List
	results := ft.Results.List

	if len(params) < 1 || len(params) > 2 {
		return ParsedMethod{}, fmt.Errorf("must have 1 or 2 params (ctx [, input])")
	}
	if !isContextType(params[0].Type) {
		return ParsedMethod{}, fmt.Errorf("first param must be context.Context")
	}

	var inputType string
	if len(params) == 2 {
		inputType = exprToString(params[1].Type)
	}

	if len(results) < 1 || len(results) > 2 {
		return ParsedMethod{}, fmt.Errorf("must return error or (SomeType, error)")
	}
	if !isErrorType(results[len(results)-1].Type) {
		return ParsedMethod{}, fmt.Errorf("last return value must be error")
	}

	var outputType string
	if len(results) == 2 {
		outputType = exprToString(results[0].Type)
	}

	return ParsedMethod{
		Name:       name,
		InputType:  inputType,
		OutputType: outputType,
	}, nil
}

func isContextType(expr ast.Expr) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == "context" && sel.Sel.Name == "Context"
}

func isErrorType(expr ast.Expr) bool {
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "error"
}

func exprToString(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return exprToString(e.X) + "." + e.Sel.Name
	case *ast.StarExpr:
		return "*" + exprToString(e.X)
	case *ast.ArrayType:
		if e.Len == nil {
			return "[]" + exprToString(e.Elt)
		}
		return fmt.Sprintf("[%s]%s", exprToString(e.Len), exprToString(e.Elt))
	default:
		return fmt.Sprintf("/* unsupported: %T */", expr)
	}
}
