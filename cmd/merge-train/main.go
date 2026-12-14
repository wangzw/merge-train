// Command merge-train is the merge-train process entry point.
package main

import (
	"os"

	"github.com/wangzw/merge-train/internal/host"
)

func main() {
	os.Exit(host.Main(os.Args[1:], os.Stdout, os.Stderr))
}
