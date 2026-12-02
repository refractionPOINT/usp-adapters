package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// Layout of a 64-bit little-endian Mach-O file, as far as we touch it.
const (
	machoMagic64 = 0xfeedfacf
	machoExecute = 0x2

	headerSize  = 32
	segmentSize = 72 // LC_SEGMENT_64, before its section headers
	sectionSize = 80
	nlistSize   = 16

	lcSegment64 = 0x19
	lcSymtab    = 0x2

	textSegment      = "__TEXT"
	infoPlistSection = "__info_plist"

	// headerReserve is what must remain free after the load commands once
	// we are done. Signing needs room there: codesign adds an
	// LC_CODE_SIGNATURE command (16 bytes) to an executable without one.
	headerReserve = 64
)

var le = binary.LittleEndian

func machoName(b []byte) string {
	return string(bytes.TrimRight(b[:16], "\x00"))
}

// embedInfoPlist adds a __TEXT,__info_plist section holding plist to the
// Mach-O executable in data, in place. The file keeps its size.
//
//   - The section header becomes the first one of the __TEXT segment, since
//     the content has the lowest address of the segment. The load commands
//     after it shift by one section header, into the header's free space.
//   - The content is written at the end of that free space, right before
//     the first section, which leaves the largest gap after the load
//     commands for whoever signs the file.
//   - Symbols refer to sections by position, so those of the sections after
//     the new one are renumbered.
func embedInfoPlist(data []byte, plist []byte) error {
	if len(data) < headerSize || le.Uint32(data[0:]) != machoMagic64 {
		return errors.New("not a 64-bit little-endian Mach-O file")
	}
	if le.Uint32(data[12:]) != machoExecute {
		return errors.New("not a Mach-O executable")
	}
	ncmds := int(le.Uint32(data[16:]))
	sizeofcmds := int(le.Uint32(data[20:]))
	endCmds := headerSize + sizeofcmds
	if endCmds > len(data) {
		return errors.New("load commands run past the end of the file")
	}

	var (
		textCmd       = -1 // offset of the __TEXT segment command
		textVMAddr    uint64
		textFileOff   uint64
		sectionsAhead = 0 // sections of the segments before __TEXT
		symtabCmd     = -1
		firstContent  = uint64(len(data)) // lowest file offset used by a section
	)
	for off, i := headerSize, 0; i < ncmds; i++ {
		if off+8 > endCmds {
			return errors.New("truncated load command")
		}
		cmd, size := le.Uint32(data[off:]), int(le.Uint32(data[off+4:]))
		if size < 8 || off+size > endCmds {
			return errors.New("bad load command size")
		}
		switch cmd {
		case lcSymtab:
			symtabCmd = off
		case lcSegment64:
			if size < segmentSize {
				return errors.New("bad segment command")
			}
			nsects := int(le.Uint32(data[off+64:]))
			if segmentSize+nsects*sectionSize > size {
				return errors.New("bad segment section count")
			}
			isText := machoName(data[off+8:]) == textSegment
			if isText {
				textCmd = off
				textVMAddr = le.Uint64(data[off+24:])
				textFileOff = le.Uint64(data[off+40:])
			} else if textCmd < 0 {
				sectionsAhead += nsects
			}
			for s := 0; s < nsects; s++ {
				sect := off + segmentSize + s*sectionSize
				if isText && machoName(data[sect:]) == infoPlistSection {
					return errors.New("already has a __TEXT,__info_plist section")
				}
				// Zero-fill sections have no content in the file.
				if offset := uint64(le.Uint32(data[sect+48:])); offset != 0 && offset < firstContent {
					firstContent = offset
				}
			}
		}
		off += size
	}
	if textCmd < 0 {
		return errors.New("no __TEXT segment")
	}
	if textFileOff != 0 {
		return errors.New("the __TEXT segment does not start with the file header")
	}
	if firstContent > uint64(len(data)) || uint64(endCmds) > firstContent {
		return errors.New("no section content after the load commands")
	}

	// Everything between the load commands and the first section must be
	// ours to use.
	free := data[endCmds:firstContent]
	if len(bytes.TrimLeft(free, "\x00")) != 0 {
		return errors.New("the space after the load commands is not empty")
	}
	// Keep the content 8-byte aligned.
	plistOff := (int(firstContent) - len(plist)) &^ 7
	if need := sectionSize + headerReserve + (int(firstContent) - plistOff); need > len(free) {
		return fmt.Errorf("not enough room in the header: %d bytes free, %d needed (plist of %d bytes)", len(free), need, len(plist))
	}

	// The new section header, first in __TEXT.
	insertAt := textCmd + segmentSize
	copy(data[insertAt+sectionSize:endCmds+sectionSize], data[insertAt:endCmds])
	sect := data[insertAt : insertAt+sectionSize]
	clear(sect)
	copy(sect[0:16], infoPlistSection)
	copy(sect[16:32], textSegment)
	le.PutUint64(sect[32:], textVMAddr+uint64(plistOff)) // addr
	le.PutUint64(sect[40:], uint64(len(plist)))          // size
	le.PutUint32(sect[48:], uint32(plistOff))            // offset
	le.PutUint32(sect[52:], 3)                           // align, as a power of two

	le.PutUint32(data[textCmd+4:], le.Uint32(data[textCmd+4:])+sectionSize) // cmdsize
	le.PutUint32(data[textCmd+64:], le.Uint32(data[textCmd+64:])+1)         // nsects
	le.PutUint32(data[20:], uint32(sizeofcmds+sectionSize))

	copy(data[plistOff:], plist)

	// Section numbers start at 1. Ours took the number of the first section
	// of __TEXT; every section from there on moved up by one.
	if symtabCmd >= 0 {
		if symtabCmd > insertAt {
			symtabCmd += sectionSize
		}
		symoff, nsyms := int(le.Uint32(data[symtabCmd+8:])), int(le.Uint32(data[symtabCmd+12:]))
		if symoff < 0 || nsyms < 0 || symoff+nsyms*nlistSize > len(data) {
			return errors.New("symbol table runs past the end of the file")
		}
		newSection := sectionsAhead + 1
		for i := 0; i < nsyms; i++ {
			nsect := &data[symoff+i*nlistSize+5]
			if int(*nsect) >= newSection {
				if *nsect == 255 {
					return errors.New("too many sections to add one")
				}
				*nsect++
			}
		}
	}
	return nil
}
