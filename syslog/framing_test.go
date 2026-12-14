package usp_syslog

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Discard warnings on a connection: the first at once, then at most one per
// interval carrying the count in between, and the remainder at close.
func TestOversizeReporterRateLimits(t *testing.T) {
	var warnings []string
	r := &oversizeReporter{warn: func(m string) { warnings = append(warnings, m) }, every: time.Minute}
	t0 := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

	r.report("first", t0)
	for i := 1; i <= 5; i++ {
		r.report("burst", t0.Add(time.Duration(i)*time.Second))
	}
	require.Equal(t, []string{"first"}, warnings)

	r.report("later", t0.Add(time.Minute))
	require.Equal(t, []string{"first", "later (and 5 other discards since the last report)"}, warnings)

	r.report("again", t0.Add(time.Minute+time.Second))
	r.flush()
	require.Equal(t, "1 other discards since the last report (max_message_size)", warnings[2])
	r.flush()
	require.Len(t, warnings, 3, "flush with nothing pending is silent")
}

// Fake firewall-style records, as sent over TLS with octet counting.
const (
	sampleKV1 = `<189>date=2026-12-14 time=09:19:17 devname="fw1" logid="0000000013" type="traffic" subtype="forward" srcip=192.0.2.10 dstip=198.51.100.7 action="accept"`
	sampleKV2 = `<190>date=2026-12-14 time=09:19:18 devname="fw1" logid="0100032001" type="event" subtype="system" msg="Administrator logged in"`
)

func octetFrame(msg string) string { return fmt.Sprintf("%d %s", len(msg), msg) }

// frameAll feeds the chunks in order and returns the messages and drop
// reports.
func frameAll(maxSize int, chunks ...string) (msgs []string, drops []string) {
	f := newStreamFramer(maxSize)
	for _, c := range chunks {
		f.feed([]byte(c),
			func(m []byte) { msgs = append(msgs, string(m)) },
			func(why string) { drops = append(drops, why) })
	}
	return msgs, drops
}

func TestFramerFramings(t *testing.T) {
	multiLine := "<13>1 2026-12-14T09:00:00Z host1.example.com app 1 - - first line\nsecond line"
	cases := []struct {
		name   string
		stream string
		want   []string
	}{
		{"lines", sampleRFC3164 + "\n" + sampleRFC5424 + "\n", []string{sampleRFC3164, sampleRFC5424}},
		{"octet counted, no separator", octetFrame(sampleKV1) + octetFrame(sampleKV2), []string{sampleKV1, sampleKV2}},
		{"octet counted, LF between frames", octetFrame(sampleKV1) + "\n" + octetFrame(sampleKV2) + "\n", []string{sampleKV1, sampleKV2}},
		{"octet counted, CRLF between frames", octetFrame(sampleKV1) + "\r\n" + octetFrame(sampleKV2) + "\r\n", []string{sampleKV1, sampleKV2}},
		{"octet counted, LF inside the count", octetFrame(sampleKV1+"\n") + octetFrame(sampleKV2+"\r\n"), []string{sampleKV1, sampleKV2}},
		{"octet counted keeps embedded newlines", octetFrame(multiLine), []string{multiLine}},
		{"mixed framings on one stream", octetFrame(sampleKV1) + sampleRFC3164 + "\n" + octetFrame(sampleKV2), []string{sampleKV1, sampleRFC3164, sampleKV2}},
		{"text line starting with a number", "12 apples and 3 pears\n2026-12-14 09:00:00 job done\n", []string{"12 apples and 3 pears", "2026-12-14 09:00:00 job done"}},
		{"zero-padded length is a line", "012 <13>abcdefgh\n", []string{"012 <13>abcdefgh"}},
		{"too many digits is a line", "1234567890 <13>x\n", []string{"1234567890 <13>x"}},
		{"length overflowing 32 bits is a line", "9999999999 <13>x\n", []string{"9999999999 <13>x"}},
		{"empty and one-byte lines", "\nx\n\r\n\n", []string{"x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msgs, drops := frameAll(0, tc.stream)
			require.Equal(t, tc.want, msgs)
			require.Empty(t, drops)
		})
	}
}

// TestFramerEverySplit cuts the stream at every pair of positions, so headers,
// lengths, messages and separators all get split across reads.
func TestFramerEverySplit(t *testing.T) {
	short1 := "<13>a"
	short2 := "<14>bc\nd"
	stream := octetFrame(short1) + "x y\n" + octetFrame(short2) + "\n7 apples\n" + octetFrame(sampleKV2)
	want := []string{short1, "x y", short2, "7 apples", sampleKV2}

	msgs, _ := frameAll(0, stream)
	require.Equal(t, want, msgs)
	for i := 0; i <= len(stream); i++ {
		for j := i; j <= len(stream); j++ {
			msgs, drops := frameAll(0, stream[:i], stream[i:j], stream[j:])
			require.Equal(t, want, msgs, "split at %d and %d", i, j)
			require.Empty(t, drops)
		}
	}
}

func TestFramerIncompleteMessageWaits(t *testing.T) {
	frame := octetFrame(sampleKV1)
	msgs, _ := frameAll(0, frame[:len(frame)-1])
	require.Empty(t, msgs, "an incomplete octet-counted message must not ship")
	msgs, _ = frameAll(0, "123")
	require.Empty(t, msgs, "a bare number may still be a header")
	msgs, _ = frameAll(0, "partial line")
	require.Empty(t, msgs)
}

func TestFramerOversizedLineDroppedWithTail(t *testing.T) {
	const max = 64
	long := strings.Repeat("A", 100)
	// The long line arrives in pieces; its tail after the drop must not ship
	// as a message, and the next line must.
	msgs, drops := frameAll(max, long[:50], long[50:]+"tail", "-end\nnext line\n")
	require.Equal(t, []string{"next line"}, msgs)
	require.Len(t, drops, 1)
	require.Contains(t, drops[0], "no line terminator")

	// A complete line over the limit, read in one piece, is dropped too.
	msgs, drops = frameAll(max, long+"\nnext line\n")
	require.Equal(t, []string{"next line"}, msgs)
	require.Len(t, drops, 1)
	require.Contains(t, drops[0], "message of 100 bytes")

	// A line exactly at the limit ships.
	exact := strings.Repeat("B", max)
	msgs, drops = frameAll(max, exact+"\n")
	require.Equal(t, []string{exact}, msgs)
	require.Empty(t, drops)
}

func TestFramerOversizedOctetCountedSkipped(t *testing.T) {
	const max = 64
	big := "<13>" + strings.Repeat("Z", 200)
	stream := octetFrame(big) + octetFrame(sampleKV2[:40])
	want := []string{sampleKV2[:40]}

	// Whole, and with the oversized message's body split across reads.
	for _, cut := range []int{len(stream), 10, 60, 150} {
		msgs, drops := frameAll(max, stream[:cut], stream[cut:])
		require.Equal(t, want, msgs, "cut at %d", cut)
		require.Len(t, drops, 1, "cut at %d", cut)
		require.Contains(t, drops[0], "octet-counted message of 204 bytes")
	}
}

// A length far beyond max_message_size is taken for a text line, not a frame
// whose skipping would discard that much of the stream.
func TestFramerImplausibleLengthIsALine(t *testing.T) {
	msgs, drops := frameAll(64, "999999999 <b>bold</b> claim\n", "5000 <13>x\n"+octetFrame("<13>ok"))
	require.Equal(t, []string{"999999999 <b>bold</b> claim", "5000 <13>x", "<13>ok"}, msgs)
	require.Empty(t, drops)
}

// Only frames that start with '<' are octet-counted, even on a connection
// that already used octet counting: a text line there still ships as a line.
func TestFramerLineAfterOctetCounted(t *testing.T) {
	msgs, drops := frameAll(0, octetFrame(sampleKV1)+"7 apples\n"+octetFrame(sampleKV2))
	require.Equal(t, []string{sampleKV1, "7 apples", sampleKV2}, msgs)
	require.Empty(t, drops)
}

// A stream that never sends a newline keeps being reported while it is
// discarded, not just once.
func TestFramerUnterminatedStreamKeepsReporting(t *testing.T) {
	const max = 64
	chunks := make([]string, 20)
	for i := range chunks {
		chunks[i] = strings.Repeat("Q", 40)
	}
	msgs, drops := frameAll(max, chunks...)
	require.Empty(t, msgs)
	require.Greater(t, len(drops), 2, "discarding must keep being reported")
	require.LessOrEqual(t, len(drops), 20*40/max+1, "at most one report per max_message_size discarded")
	require.Contains(t, drops[1], "still discarding")
}

// A long line fed one byte per read, then the next line: both ship whole.
func TestFramerLongLineByteByByte(t *testing.T) {
	long := "<13>" + strings.Repeat("L", 64*1024)
	stream := long + "\n" + octetFrame(sampleKV1) + "short\n"
	chunks := make([]string, len(stream))
	for i := range stream {
		chunks[i] = stream[i : i+1]
	}
	msgs, drops := frameAll(0, chunks...)
	require.Equal(t, []string{long, sampleKV1, "short"}, msgs)
	require.Empty(t, drops)
}

func TestFramerReportsOctetCounting(t *testing.T) {
	f := newStreamFramer(0)
	nop := func([]byte) {}
	f.feed([]byte(sampleRFC3164+"\n"), nop, func(string) {})
	require.False(t, f.sawOctetCounted)
	f.feed([]byte(octetFrame(sampleKV1)), nop, func(string) {})
	require.True(t, f.sawOctetCounted)
}
