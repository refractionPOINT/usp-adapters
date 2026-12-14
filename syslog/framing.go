package usp_syslog

import (
	"bytes"
	"fmt"
	"time"
)

// defaultMaxMessageSize bounds one syslog message, and so the data buffered
// for one TCP connection while a message is incomplete.
const defaultMaxMessageSize = 1024 * 1024

// maxFrameLenDigits is the most digits accepted in an octet-counted frame's
// length: 9 digits always fit in an int, even on 32-bit platforms.
const maxFrameLenDigits = 9

// maxOversizeFactor bounds how far over max_message_size an octet-counted
// length may be. A larger "length" is far more likely a text line that
// happens to start with a number than a real frame, and skipping it as a
// frame would discard that much of the stream.
const maxOversizeFactor = 64

// streamFramer splits a TCP syslog stream into messages. It accepts both
// framings of RFC 6587, decided frame by frame as rsyslog does:
//
//   - Octet counting ("MSG-LEN SP SYSLOG-MSG", the framing RFC 5425 requires
//     for syslog over TLS): a frame is a decimal length, a space and the
//     message. Many senders use it when TLS is enabled, and send no newline
//     between messages.
//   - Non-transparent framing: each message ends with a newline (LF).
//
// A frame is read as octet-counted when it starts with a non-zero digit, at
// most maxFrameLenDigits digits and a space, followed by '<' (the start of a
// syslog message's PRI). Any other frame is a line, so text lines that start
// with a number are unaffected. A sender that frames bodies without a PRI
// (such as bare JSON) is not detected: its stream has no newline, so it is
// discarded with a warning per max_message_size of data.
type streamFramer struct {
	maxSize int
	buf     []byte
	// discard is how many bytes of an oversized octet-counted message are
	// still to be skipped.
	discard int
	// skipLine is set after an oversized line was dropped: the rest of it,
	// up to its newline, is skipped too, so its tail does not ship as a
	// message of its own. skipped counts the bytes skipped since the last
	// report, so a stream that never sends a newline keeps being reported.
	skipLine bool
	skipped  int
	// scanned is how many bytes at the start of buf are known to hold no
	// newline, so a long line is searched only once per byte.
	scanned int
	// sawOctetCounted is set once a frame was read as octet-counted.
	sawOctetCounted bool
}

func newStreamFramer(maxSize int) *streamFramer {
	if maxSize <= 0 {
		maxSize = defaultMaxMessageSize
	}
	return &streamFramer{maxSize: maxSize}
}

// feed adds data read from the stream. emit is called with each complete
// message, in order; the slice is only valid during the call. drop is called
// with a description each time data is discarded because a message is larger
// than maxSize.
func (f *streamFramer) feed(data []byte, emit func([]byte), drop func(string)) {
	if f.discard > 0 {
		n := min(f.discard, len(data))
		f.discard -= n
		data = data[n:]
	}
	if f.skipLine {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			f.skipped += len(data)
			if f.skipped > f.maxSize {
				drop(fmt.Sprintf("still discarding: %d more bytes with no line terminator (max_message_size is %d bytes); the sender's framing may not be recognized", f.skipped, f.maxSize))
				f.skipped = 0
			}
			return
		}
		f.skipLine = false
		f.skipped = 0
		data = data[i+1:]
	}
	f.buf = append(f.buf, data...)

	off := 0
	for off < len(f.buf) {
		frame := f.buf[off:]
		msgLen, hdrLen, state := f.parseOctetCount(frame)
		switch state {
		case frameNeedMore:
			// At most maxFrameLenDigits+2 bytes: wait for the rest.
			f.compact(off)
			return
		case frameOctetCounted:
			f.sawOctetCounted = true
			if msgLen > f.maxSize {
				drop(fmt.Sprintf("discarded an octet-counted message of %d bytes (max_message_size is %d bytes)", msgLen, f.maxSize))
				if available := len(frame) - hdrLen; available < msgLen {
					f.discard = msgLen - available
					f.compact(len(f.buf))
					return
				}
				off += hdrLen + msgLen
				continue
			}
			if len(frame) < hdrLen+msgLen {
				f.compact(off)
				return
			}
			emit(trimLineEnd(frame[hdrLen : hdrLen+msgLen]))
			off += hdrLen + msgLen
		default:
			from := 0
			if off == 0 {
				// A line still pending from the previous read: its start
				// was already searched.
				from = f.scanned
			}
			i := bytes.IndexByte(frame[from:], '\n')
			if i < 0 {
				if len(frame) > f.maxSize {
					drop(fmt.Sprintf("discarded a message of more than %d bytes with no line terminator (max_message_size is %d bytes)", f.maxSize, f.maxSize))
					f.skipLine = true
					f.scanned = 0
					f.compact(len(f.buf))
					return
				}
				f.compact(off)
				// The buffer now holds just this line, with no newline.
				f.scanned = len(f.buf)
				return
			}
			i += from
			f.scanned = 0
			switch {
			case i > f.maxSize:
				drop(fmt.Sprintf("discarded a message of %d bytes (max_message_size is %d bytes)", i, f.maxSize))
			case i == 0 || (i == 1 && frame[0] == '\r'):
				// An empty LF or CRLF line, such as a separator between
				// octet-counted frames: nothing to ship.
			default:
				emit(frame[:i])
			}
			off += i + 1
		}
	}
	f.compact(off)
}

// compact drops the first off bytes of the buffer. A buffer that grew for a
// large message is released once empty.
func (f *streamFramer) compact(off int) {
	if off == len(f.buf) {
		if cap(f.buf) > 4*readBufferSize {
			f.buf = nil
		} else {
			f.buf = f.buf[:0]
		}
		return
	}
	if off > 0 {
		f.buf = f.buf[:copy(f.buf, f.buf[off:])]
	}
}

type frameState int

const (
	frameLine frameState = iota
	frameOctetCounted
	frameNeedMore
)

// parseOctetCount reports whether frame starts with an octet-counted header
// (MSG-LEN, a space, then '<'), and if so the message length and the header
// length.
// frameNeedMore means the frame could still be either.
func (f *streamFramer) parseOctetCount(frame []byte) (msgLen int, hdrLen int, state frameState) {
	if len(frame) == 0 || frame[0] < '1' || frame[0] > '9' {
		return 0, 0, frameLine
	}
	i := 0
	for ; i < len(frame) && frame[i] >= '0' && frame[i] <= '9'; i++ {
		if i == maxFrameLenDigits {
			return 0, 0, frameLine
		}
		msgLen = msgLen*10 + int(frame[i]-'0')
	}
	if i == len(frame) {
		return 0, 0, frameNeedMore
	}
	if frame[i] != ' ' || msgLen/maxOversizeFactor > f.maxSize {
		return 0, 0, frameLine
	}
	if i+1 == len(frame) {
		return 0, 0, frameNeedMore
	}
	if frame[i+1] != '<' {
		return 0, 0, frameLine
	}
	return msgLen, i + 1, frameOctetCounted
}

// oversizeReportInterval is the least time between two warnings about
// discarded messages on one connection.
const oversizeReportInterval = time.Minute

// oversizeReporter rate-limits the warnings for messages a connection's
// framer discards: the first is reported at once, later ones at most once per
// interval, with a count of those in between, and the rest when the
// connection ends.
type oversizeReporter struct {
	warn    func(string)
	every   time.Duration
	last    time.Time
	pending int
}

func (r *oversizeReporter) report(why string, now time.Time) {
	if !r.last.IsZero() && now.Sub(r.last) < r.every {
		r.pending++
		return
	}
	if r.pending > 0 {
		why = fmt.Sprintf("%s (and %d other discards since the last report)", why, r.pending)
	}
	r.warn(why)
	r.last = now
	r.pending = 0
}

func (r *oversizeReporter) flush() {
	if r.pending > 0 {
		r.warn(fmt.Sprintf("%d other discards since the last report (max_message_size)", r.pending))
		r.pending = 0
	}
}

// trimLineEnd removes a trailing LF or CRLF that some senders add inside an
// octet-counted message.
func trimLineEnd(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
		if n := len(b); n > 0 && b[n-1] == '\r' {
			b = b[:n-1]
		}
	}
	return b
}
