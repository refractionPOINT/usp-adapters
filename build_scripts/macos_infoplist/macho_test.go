package main

import (
	"bytes"
	"debug/macho"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const helperProgram = `package main

import "fmt"

func main() { fmt.Println("still runs") }
`

// buildDarwin cross-compiles a small program the way the release builds the
// adapter: Go's own linker, no cgo.
func buildDarwin(t *testing.T, arch string, flags ...string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(helperProgram), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/helper\n\ngo 1.23\n"), 0600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "helper")
	cmd := exec.Command("go", append(append([]string{"build"}, flags...), "-o", out, ".")...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOOS=darwin", "GOARCH="+arch, "CGO_ENABLED=0", "GOFLAGS=", "GOWORK=off")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, b)
	}
	return out
}

// symbolSections maps each symbol defined in a section to the name of that
// section.
func symbolSections(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := macho.Open(path)
	if err != nil {
		t.Fatalf("macho.Open(): %v", err)
	}
	defer f.Close()
	if f.Symtab == nil {
		t.Fatal("no symbol table")
	}
	m := map[string]string{}
	for _, s := range f.Symtab.Syms {
		if s.Sect == 0 {
			continue
		}
		if int(s.Sect) > len(f.Sections) {
			t.Fatalf("symbol %s refers to section %d of %d", s.Name, s.Sect, len(f.Sections))
		}
		m[s.Name] = f.Sections[s.Sect-1].Seg + "," + f.Sections[s.Sect-1].Name
	}
	return m
}

func TestEmbedInfoPlist(t *testing.T) {
	plist := infoPlist("v1.2.3", 2026)
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			t.Parallel()
			path := buildDarwin(t, arch)
			before := symbolSections(t, path)
			if len(before) == 0 {
				t.Fatal("the helper has no symbols to check")
			}
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			if err := embedFile(path, plist); err != nil {
				t.Fatalf("embedFile(): %v", err)
			}

			f, err := macho.Open(path)
			if err != nil {
				t.Fatalf("the result is not a readable Mach-O file: %v", err)
			}
			defer f.Close()
			sect := f.Section("__info_plist")
			if sect == nil || sect.Seg != "__TEXT" {
				t.Fatalf("no __TEXT,__info_plist section: %+v", sect)
			}
			got, err := sect.Data()
			if err != nil || !bytes.Equal(got, plist) {
				t.Fatalf("section content differs from the plist (%v):\n%s", err, got)
			}
			text := f.Segment("__TEXT")
			if sect.Addr != text.Addr+uint64(sect.Offset) {
				t.Errorf("section address %#x does not match its offset %#x in a segment at %#x", sect.Addr, sect.Offset, text.Addr)
			}
			// It sits in the header's free space: after the load commands,
			// with room left for a signature command, before any code.
			endCmds := uint64(headerSize) + uint64(f.Cmdsz)
			code := f.Section("__text")
			if uint64(sect.Offset) < endCmds+headerReserve || uint64(sect.Offset)+sect.Size > uint64(code.Offset) {
				t.Errorf("section at [%d, %d) is not between the load commands (end %d, plus %d reserved) and the code (%d)",
					sect.Offset, uint64(sect.Offset)+sect.Size, endCmds, headerReserve, code.Offset)
			}

			// Every symbol is still in the section it was in.
			after := symbolSections(t, path)
			if len(after) != len(before) {
				t.Fatalf("%d symbols with a section, %d before", len(after), len(before))
			}
			for name, section := range before {
				if after[name] != section {
					t.Fatalf("symbol %s moved from %s to %s", name, section, after[name])
				}
			}

			// The file keeps its size, and only the header page changed,
			// apart from the section numbers in the symbol table (link-edit data).
			modified, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(modified) != len(original) {
				t.Fatalf("size changed from %d to %d", len(original), len(modified))
			}
			linkedit := f.Segment("__LINKEDIT")
			if linkedit == nil || linkedit.Offset <= uint64(code.Offset) {
				t.Fatalf("unexpected __LINKEDIT segment: %+v", linkedit)
			}
			if !bytes.Equal(modified[code.Offset:linkedit.Offset], original[code.Offset:linkedit.Offset]) {
				t.Fatal("content between the header and the link-edit data changed")
			}

			// A second run must not stack a second section.
			if err := embedFile(path, plist); err == nil || !strings.Contains(err.Error(), "already has") {
				t.Fatalf("embedding twice: %v", err)
			}

			runOnThisMac(t, path, arch)
		})
	}
}

// The release builds are stripped (-s -w), which leaves little or nothing in
// the symbol table to renumber.
func TestEmbedInfoPlistInStrippedExecutable(t *testing.T) {
	plist := infoPlist("v1.2.3", 2026)
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			t.Parallel()
			path := buildDarwin(t, arch, "-trimpath", "-ldflags=-s -w")
			if err := embedFile(path, plist); err != nil {
				t.Fatalf("embedFile(): %v", err)
			}
			f, err := macho.Open(path)
			if err != nil {
				t.Fatalf("the result is not a readable Mach-O file: %v", err)
			}
			defer f.Close()
			sect := f.Section("__info_plist")
			if sect == nil {
				t.Fatal("no __info_plist section")
			}
			if got, err := sect.Data(); err != nil || !bytes.Equal(got, plist) {
				t.Fatalf("section content differs from the plist (%v)", err)
			}
			runOnThisMac(t, path, arch)
		})
	}
}

// On a Mac, check with the system's own tools: the modified executable can be
// signed, the signature sees the plist, and the program runs.
func runOnThisMac(t *testing.T, path string, arch string) {
	t.Helper()
	if runtime.GOOS != "darwin" {
		return
	}
	if _, err := exec.LookPath("codesign"); err != nil {
		return
	}
	if b, err := exec.Command("codesign", "-f", "-s", "-", path).CombinedOutput(); err != nil {
		t.Fatalf("codesign: %v\n%s", err, b)
	}
	if b, err := exec.Command("codesign", "--verify", "--strict", path).CombinedOutput(); err != nil {
		t.Fatalf("codesign --verify: %v\n%s", err, b)
	}
	b, err := exec.Command("codesign", "-dv", path).CombinedOutput()
	if err != nil || !strings.Contains(string(b), "Info.plist entries=8") {
		t.Fatalf("codesign does not see the plist (%v):\n%s", err, b)
	}
	if arch != runtime.GOARCH {
		return // Running the other architecture depends on Rosetta.
	}
	if b, err := exec.Command(path).CombinedOutput(); err != nil || string(b) != "still runs\n" {
		t.Fatalf("the modified executable does not run (%v):\n%s", err, b)
	}
}

func TestEmbedInfoPlistRefusals(t *testing.T) {
	t.Parallel()
	if err := embedInfoPlist([]byte("MZ this is not a Mach-O file at all, not even close"), infoPlist("v1.2.3", 2026)); err == nil {
		t.Error("a non Mach-O file was accepted")
	}

	path := buildDarwin(t, "arm64")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A plist that does not fit must fail without leaving a half-written file.
	data := bytes.Clone(original)
	err = embedInfoPlist(data, bytes.Repeat([]byte("x"), 4096))
	if err == nil || !strings.Contains(err.Error(), "not enough room") {
		t.Fatalf("an oversized plist: %v", err)
	}
	if !bytes.Equal(data, original) {
		t.Error("a refused file was modified")
	}
}

func TestInfoPlistContent(t *testing.T) {
	plist := string(infoPlist("v1.2.3", 2026))
	for _, want := range []string{
		"<key>CFBundleName</key><string>LimaCharlie Adapter</string>",
		"<key>CFBundleShortVersionString</key><string>1.2.3</string>",
		"<key>CFBundleVersion</key><string>1.2.3</string>",
		"<key>NSHumanReadableCopyright</key><string>Copyright (C) 2026 refractionPOINT</string>",
	} {
		if !strings.Contains(plist, want) {
			t.Errorf("the plist lacks %s:\n%s", want, plist)
		}
	}
	// See infoPlist for why.
	if strings.Contains(plist, "CFBundleIdentifier") {
		t.Error("the plist must not carry a CFBundleIdentifier")
	}
	// A tag of another form is shown as is, safely.
	if odd := string(infoPlist("nightly<&>", 2026)); !strings.Contains(odd, "<string>nightly&lt;&amp;&gt;</string>") {
		t.Errorf("unexpected plist for an odd tag:\n%s", odd)
	}
	if len(plist) > 800 {
		t.Errorf("the plist grew to %d bytes: it has to fit in the executable's header", len(plist))
	}
}
