//go:build !darwin

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "dolores client requires macOS (CoreAudio VoiceProcessingIO)")
	os.Exit(1)
}
