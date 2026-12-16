// Prints the table in src/executor/regexp_classes.rs: the \p{...} names Go's regexp
// accepts (OpenTofu 1.11.5 is built with Go 1.26), keyed as regexp/syntax canonicalizes them.
//
//	go run scripts/gen-go-regexp-classes.go   # paste the output into the table
//
//go:build ignore

package main

import (
	"fmt"
	"sort"
	"unicode"
)

func canonicalName(name string) string {
	var b []byte
	first := true
	for i := range len(name) {
		c := name[i]
		switch {
		case c == '_' || c == '-' || c == ' ':
			c = ' '
		case first:
			if 'a' <= c && c <= 'z' {
				c -= 'a' - 'A'
			}
			first = false
		default:
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
		}
		if c == ' ' {
			continue
		}
		b = append(b, c)
	}
	return string(b)
}

func main() {
	out := map[string]string{}
	for k := range unicode.Categories {
		if canonicalName(k) != k {
			continue
		}
		out[k] = "gc:" + k
	}
	for k := range unicode.Scripts {
		if canonicalName(k) != k {
			continue
		}
		if _, ok := out[k]; !ok {
			out[k] = "sc:" + k
		}
	}
	for k, v := range unicode.CategoryAliases {
		c := canonicalName(k)
		if _, ok := out[c]; !ok {
			out[c] = "gc:" + v
		}
	}
	out["Any"] = "any"
	out["Assigned"] = "assigned"
	out["Ascii"] = "ascii"
	out["Lc"] = "gc:LC"
	keys := make([]string, 0, len(out))
	for k := range out {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("    (%q, %q),\n", k, out[k])
	}
}
