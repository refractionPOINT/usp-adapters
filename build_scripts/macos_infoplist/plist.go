package main

import (
	"encoding/xml"
	"fmt"
	"regexp"
	"strings"
)

const (
	adapterDisplayName = "LimaCharlie Adapter"
	adapterExecutable  = "lc_adapter"
	adapterCompany     = "refractionPOINT"
)

var reVersionTag = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+`)

// displayVersion is the version as shown to a user: a vMAJOR.MINOR.PATCH tag
// without its "v", anything else as is.
func displayVersion(tag string) string {
	if reVersionTag.MatchString(tag) {
		return strings.TrimPrefix(tag, "v")
	}
	return tag
}

// infoPlist is the Info.plist to embed. It is kept small: it has to fit in
// the space left in the executable's header.
//
// There is deliberately no CFBundleIdentifier. With one, Apple's notary
// service has been seen to issue a ticket per architecture instead of one
// for the file, and codesign would stop deriving the signing identifier from
// the file name as it does today.
func infoPlist(tag string, year int) []byte {
	version := displayVersion(tag)
	entries := [][2]string{
		{"CFBundleDevelopmentRegion", "en"},
		{"CFBundleExecutable", adapterExecutable},
		{"CFBundleInfoDictionaryVersion", "6.0"},
		{"CFBundleName", adapterDisplayName},
		{"CFBundleDisplayName", adapterDisplayName},
		{"CFBundleShortVersionString", version},
		{"CFBundleVersion", version},
		{"NSHumanReadableCopyright", fmt.Sprintf("Copyright (C) %d %s", year, adapterCompany)},
	}
	b := strings.Builder{}
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n<dict>\n")
	for _, e := range entries {
		b.WriteString("<key>" + e[0] + "</key><string>")
		xml.EscapeText(&b, []byte(e[1]))
		b.WriteString("</string>\n")
	}
	b.WriteString("</dict>\n</plist>\n")
	return []byte(b.String())
}
