package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"unicode"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: geflecht-gen <command> [flags] <InterfaceName>")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "broker", "nats":
		runBroker(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		os.Exit(1)
	}
}

func runBroker(args []string) {
	fs := flag.NewFlagSet("broker", flag.ExitOnError)
	serviceID := fs.String("service", "", "service ID used in broker routing")
	fs.Parse(args)

	if *serviceID == "" {
		fmt.Fprintln(os.Stderr, "missing --service flag")
		os.Exit(1)
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: geflecht-gen broker --service <id> <InterfaceName>")
		os.Exit(1)
	}

	interfaceName := fs.Arg(0)

	methods, packageName, err := parseInterface(".", interfaceName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse error: %v\n", err)
		os.Exit(1)
	}

	output, err := generate(packageName, *serviceID, interfaceName, methods)
	if err != nil {
		fmt.Fprintf(os.Stderr, "generate error: %v\n", err)
		os.Exit(1)
	}

	filename := toSnakeCase(interfaceName) + ".gen.go"
	if err := os.WriteFile(filename, output, 0644); err != nil {
		fmt.Fprintf(os.Stderr, "write error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("generated %s\n", filename)
}

func toSnakeCase(s string) string {
	runes := []rune(s)
	var result []rune
	for i, r := range runes {
		if unicode.IsUpper(r) && i > 0 && unicode.IsLower(runes[i-1]) {
			result = append(result, '_')
		}
		result = append(result, unicode.ToLower(r))
	}
	return strings.ToLower(string(result))
}
