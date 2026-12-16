package main

import "runtime/debug"

// adapterVersion is the release this binary was built for, set at build time
// with -ldflags "-X main.adapterVersion=...". Empty in a development build.
var adapterVersion = ""

// buildVersion is the release this binary was built for or, in a development
// build, the version Go derived from the source checkout.
func buildVersion() string {
	if adapterVersion != "" {
		return adapterVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "(devel)"
}

// isVersionRequest tells whether the command line only asks which version
// this is. The flag must come first, where a Windows service action goes:
// those all have another name.
func isVersionRequest(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "-V", "-version", "--version":
		return true
	}
	return false
}
