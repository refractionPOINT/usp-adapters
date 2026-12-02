// Command macos_infoplist embeds an Info.plist into macOS executables of the
// adapter, giving them a display name, a version and a copyright the way an
// application bundle has.
//
// macOS reads this from a __TEXT,__info_plist section of the executable.
// Apple's linker creates it with -sectcreate, but the adapters are
// cross-compiled with Go's own linker, which cannot. So this adds the section
// to a finished executable: its header goes with the load commands and its
// content in the unused space that follows them, before the first byte of
// code. Nothing else in the file moves.
//
// Run it BEFORE signing: the change invalidates any existing code signature,
// including the ad-hoc one Go's linker puts on arm64 executables, and such a
// binary does not run on Apple Silicon until it is signed again.
//
// Usage: macos_infoplist -version <tag> <executable>...
package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	version := flag.String("version", "", "release tag, e.g. v1.2.3")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: macos_infoplist -version <tag> <executable>...")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *version == "" || flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	plist := infoPlist(*version, time.Now().UTC().Year())
	for _, path := range flag.Args() {
		if err := embedFile(path, plist); err != nil {
			fmt.Fprintf(os.Stderr, "macos_infoplist: %s: %v\n", path, err)
			os.Exit(1)
		}
		fmt.Printf("embedded Info.plist (%d bytes, version %s) in %s\n", len(plist), displayVersion(*version), path)
	}
}

// embedFile replaces the executable with one that carries the plist.
func embedFile(path string, plist []byte) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := embedInfoPlist(data, plist); err != nil {
		return err
	}
	tmp := path + ".infoplist.tmp"
	if err := os.WriteFile(tmp, data, info.Mode().Perm()); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}
