// Command brigada runs GitHub Actions jobs on Kubernetes, one pod per job.
package main

import (
	"fmt"
	"runtime/debug"
)

func main() {
	info, _ := debug.ReadBuildInfo()
	fmt.Println("brigada", info.Main.Version)
}
