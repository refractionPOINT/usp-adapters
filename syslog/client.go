package usp_syslog

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
	"github.com/refractionPOINT/usp-adapters/utils"
)

const (
	defaultWriteTimeout = 60 * 10
	udpBufferSize       = 64 * 1024
	readBufferSize      = 16 * 1024
	maxDatagramSize     = 64 * 1024
)

// tlsHandshakeTimeout bounds how long a TLS client may take to complete the
// handshake, so a client that connects and never speaks does not hold a
// goroutine forever. A variable only so tests can shorten it.
var tlsHandshakeTimeout = 30 * time.Second

// uspSink is the subset of *uspclient.Client the adapter depends on. Expressing
// it as an interface lets tests substitute an in-memory sink for the real
// LimaCharlie client; *uspclient.Client satisfies it unchanged.
type uspSink interface {
	Ship(message *protocol.DataMessage, timeout time.Duration) error
	Drain(timeout time.Duration) error
	Close() ([]*protocol.DataMessage, error)
}

type SyslogAdapter struct {
	conf         SyslogConfig
	listener     net.Listener
	udpListener  *net.UDPConn
	connMutex    sync.Mutex
	wg           sync.WaitGroup
	isRunning    uint32
	uspClient    uspSink
	writeTimeout time.Duration

	filter      *syslogFilter // nil when no filtering is configured
	drops       dropStats
	reportEvery time.Duration
	stopReport  chan struct{} // closed by Close to stop the drop reporter
	closeOnce   sync.Once
}

type SyslogConfig struct {
	ClientOptions     uspclient.ClientOptions `json:"client_options" yaml:"client_options"`
	Port              uint16                  `json:"port" yaml:"port"`
	Interface         string                  `json:"iface" yaml:"iface"`
	IsUDP             bool                    `json:"is_udp,omitempty" yaml:"is_udp,omitempty"`
	SslCertPath       string                  `json:"ssl_cert" yaml:"ssl_cert"`
	SslKeyPath        string                  `json:"ssl_key" yaml:"ssl_key"`
	MutualTlsCertPath string                  `json:"mutual_tls_cert,omitempty" yaml:"mutual_tls_cert,omitempty"`
	WriteTimeoutSec   uint64                  `json:"write_timeout_sec,omitempty" yaml:"write_timeout_sec,omitempty"`
	// MaxMessageSize bounds one TCP syslog message in bytes (default 1 MiB).
	// A larger message is discarded with a warning.
	MaxMessageSize uint64 `json:"max_message_size,omitempty" yaml:"max_message_size,omitempty"`

	// Filtering, applied before anything is sent to LimaCharlie, to reduce
	// ingestion. Not a security boundary: UDP source addresses can be
	// spoofed. See filter.go.
	// IPs or CIDR ranges. When non-empty, only these senders are accepted.
	AllowedSources filterList `json:"allowed_sources,omitempty" yaml:"allowed_sources,omitempty"`
	// IPs or CIDR ranges always dropped, even if also in AllowedSources.
	DeniedSources filterList `json:"denied_sources,omitempty" yaml:"denied_sources,omitempty"`
	// Regular expressions (RE2); a line matching any of them is dropped.
	DropPatterns filterList `json:"drop_patterns,omitempty" yaml:"drop_patterns,omitempty"`
}

func (c *SyslogConfig) Validate() error {
	if err := c.ClientOptions.Validate(); err != nil {
		return fmt.Errorf("client_options: %v", err)
	}
	if c.Port == 0 {
		return errors.New("missing port")
	}
	if _, err := newSyslogFilter(c); err != nil {
		return err
	}
	return nil
}

func NewSyslogAdapter(ctx context.Context, conf SyslogConfig) (*SyslogAdapter, chan struct{}, error) {
	return newSyslogAdapter(ctx, conf, nil)
}

// newSyslogAdapter is the implementation behind NewSyslogAdapter. When sink is
// non-nil it is used in place of a real LimaCharlie client -- the seam tests
// use to capture shipped events.
func newSyslogAdapter(ctx context.Context, conf SyslogConfig, sink uspSink) (*SyslogAdapter, chan struct{}, error) {
	a := &SyslogAdapter{
		conf:      conf,
		isRunning: 1,
	}

	if a.conf.WriteTimeoutSec == 0 {
		a.conf.WriteTimeoutSec = defaultWriteTimeout
	}
	a.writeTimeout = time.Duration(a.conf.WriteTimeoutSec) * time.Second

	if conf.IsUDP && (conf.SslCertPath != "" || conf.SslKeyPath != "") {
		return nil, nil, errors.New("ssl cannot be enabled for udp")
	}

	filter, err := newSyslogFilter(&a.conf)
	if err != nil {
		return nil, nil, err
	}
	a.filter = filter

	addr := fmt.Sprintf("%s:%d", conf.Interface, conf.Port)
	var l net.Listener
	var ul *net.UDPConn
	if conf.SslCertPath != "" && conf.SslKeyPath != "" {
		var cert tls.Certificate
		cert, err = tls.LoadX509KeyPair(conf.SslCertPath, conf.SslKeyPath)
		if err != nil {
			return nil, nil, fmt.Errorf("error loading certificate with cert path '%s' and key path '%s': %s", conf.SslCertPath, conf.SslKeyPath, err)
		}
		tlsConfig := tls.Config{
			Certificates: []tls.Certificate{cert},
		}

		// If mutual TLS is enabled, load the client certificate.
		if conf.MutualTlsCertPath != "" {
			caCert, err := os.ReadFile(conf.MutualTlsCertPath)
			if err != nil {
				return nil, nil, fmt.Errorf("error loading mutual TLS certificate with path '%s': %s", conf.MutualTlsCertPath, err)
			}
			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)
			tlsConfig.ClientCAs = caCertPool
			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		}

		l, err = tls.Listen("tcp", addr, &tlsConfig)
	} else if conf.IsUDP {
		var udpAddr *net.UDPAddr
		if udpAddr, err = net.ResolveUDPAddr("udp", addr); err != nil {
			return nil, nil, err
		}
		ul, err = net.ListenUDP("udp", udpAddr)
		if err == nil {
			ul.SetReadBuffer(udpBufferSize)
		}
	} else {
		l, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, nil, err
	}

	if sink != nil {
		a.uspClient = sink
	} else {
		var uspClient *uspclient.Client
		uspClient, err = uspclient.NewClient(ctx, conf.ClientOptions)
		if err != nil {
			if l != nil {
				l.Close()
			} else {
				ul.Close()
			}
			return nil, nil, err
		}
		a.uspClient = uspClient
	}

	a.listener = l
	a.udpListener = ul

	if a.filter != nil {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("syslog filter active: %d allowed sources, %d denied sources, %d drop patterns",
			len(a.filter.allowed), len(a.filter.denied), len(a.filter.dropPatterns)))
		a.reportEvery = dropReportInterval
		a.drops.since = time.Now()
		a.stopReport = make(chan struct{})
		go a.reportDrops()
	}

	chStopped := make(chan struct{})
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		defer close(chStopped)
		if conf.IsUDP {
			a.handleDatagrams()
		} else {
			a.handleTCPConnections()
		}
	}()

	return a, chStopped, nil
}

func (a *SyslogAdapter) Close() error {
	defer utils.StopBlockedProducers(a.uspClient)()
	a.conf.ClientOptions.DebugLog("closing")
	atomic.StoreUint32(&a.isRunning, 0)
	var err1 error
	if a.listener != nil {
		err1 = a.listener.Close()
	} else {
		err1 = a.udpListener.Close()
	}
	err2 := a.uspClient.Drain(1 * time.Minute)
	_, err3 := utils.CloseUSP(a.uspClient, a.conf.ClientOptions)
	// The final drop report comes last, so it also counts what the
	// connection handlers dropped while the adapter was draining. Close
	// does not wait for the periodic reporter: it may be inside the
	// OnWarning callback, and that callback may itself call Close. So a
	// periodic report already under way may reach OnWarning just after
	// Close returns; drops are counted once either way.
	if a.filter != nil {
		a.closeOnce.Do(func() { close(a.stopReport) })
		a.logDropReport()
	}
	return errors.Join(err1, err2, err3)
}

func (a *SyslogAdapter) handleTCPConnections() {
	a.conf.ClientOptions.DebugLog(fmt.Sprintf("listening for connections on %s:%d", a.conf.Interface, a.conf.Port))

	var err error

	defer a.conf.ClientOptions.DebugLog(fmt.Sprintf("stopped listening for connections on %s:%d (%v)", a.conf.Interface, a.conf.Port, err))

	for atomic.LoadUint32(&a.isRunning) == 1 {
		var conn net.Conn
		conn, err = a.listener.Accept()
		if err != nil {
			break
		}
		if sender := senderAddr(conn.RemoteAddr()); !a.filter.allowsSource(sender) {
			// Refused before any TLS handshake or read: nothing from this
			// sender reaches LimaCharlie.
			conn.Close()
			a.drops.add(dropConnection, sender)
			continue
		}
		a.connMutex.Lock()
		if atomic.LoadUint32(&a.isRunning) == 0 {
			a.connMutex.Unlock()
			conn.Close()
			break
		}
		a.wg.Add(1)
		a.connMutex.Unlock()
		go func() {
			defer a.wg.Done()
			a.handleConnection(conn)
		}()
	}
}

func (a *SyslogAdapter) handleConnection(conn net.Conn) {
	a.conf.ClientOptions.DebugLog(fmt.Sprintf("handling new connection from %+v", conn.RemoteAddr()))
	defer func() {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("connection from %+v leaving", conn.RemoteAddr()))
		conn.Close()
	}()

	if tlsConn, ok := conn.(*tls.Conn); ok {
		// Handshake explicitly so its failure is reported as what it is,
		// rather than surfacing as a read error on the first Read.
		tlsConn.SetDeadline(time.Now().Add(tlsHandshakeTimeout))
		if err := tlsConn.Handshake(); err != nil {
			// A client closing without sending anything (a load balancer
			// or probe health check) is not a failure, as it was not when
			// the handshake ran inside the first Read.
			if !errors.Is(err, io.EOF) {
				a.conf.ClientOptions.OnWarning(fmt.Sprintf("tls handshake with %s failed: %v", conn.RemoteAddr(), err))
			}
			return
		}
		tlsConn.SetDeadline(time.Time{})
	}

	sender := senderAddr(conn.RemoteAddr())
	framer := newStreamFramer(a.maxMessageSize())
	emit := func(msg []byte) { a.handleLine(msg, sender) }
	drops := &oversizeReporter{
		warn: func(msg string) {
			a.conf.ClientOptions.OnWarning(fmt.Sprintf("connection from %s: %s", conn.RemoteAddr(), msg))
		},
		every: oversizeReportInterval,
	}
	defer drops.flush()
	drop := func(why string) { drops.report(why, time.Now()) }
	reportedFraming := false

	readBuffer := make([]byte, readBufferSize)
	for atomic.LoadUint32(&a.isRunning) == 1 {
		sizeRead, err := conn.Read(readBuffer)
		if err != nil {
			if err != io.EOF {
				a.conf.ClientOptions.OnWarning(fmt.Sprintf("conn.Read(): %v", err))
			}
			return
		}

		framer.feed(readBuffer[:sizeRead], emit, drop)
		if framer.sawOctetCounted && !reportedFraming {
			reportedFraming = true
			a.conf.ClientOptions.DebugLog(fmt.Sprintf("connection from %+v uses octet-counted framing (RFC 6587)", conn.RemoteAddr()))
		}
	}
}

// handleDatagrams reads the UDP socket. Datagram syslog contains one record
// per datagram, and each datagram carries its own sender address, which the
// source filter checks.
func (a *SyslogAdapter) handleDatagrams() {
	conn := a.udpListener
	a.conf.ClientOptions.DebugLog(fmt.Sprintf("listening for datagrams on %s:%d", a.conf.Interface, a.conf.Port))
	defer func() {
		a.conf.ClientOptions.DebugLog(fmt.Sprintf("stopped listening for datagrams on %s:%d", a.conf.Interface, a.conf.Port))
		conn.Close()
	}()

	// Large enough for any UDP datagram, so a record is never truncated
	// (which would also hide part of it from drop_patterns).
	readBuffer := make([]byte, maxDatagramSize)
	for atomic.LoadUint32(&a.isRunning) == 1 {
		sizeRead, from, err := conn.ReadFromUDPAddrPort(readBuffer)
		if err != nil {
			if err != io.EOF && atomic.LoadUint32(&a.isRunning) == 1 {
				a.conf.ClientOptions.OnWarning(fmt.Sprintf("conn.Read(): %v", err))
			}
			return
		}
		sender := normalizeSender(from.Addr())
		if !a.filter.allowsSource(sender) {
			a.drops.add(dropDatagram, sender)
			continue
		}
		a.handleLine(readBuffer[:sizeRead], sender)
	}
}

// reportDrops logs, every reportEvery, what the filter dropped, so an
// operator can confirm the filter does what they meant. Close logs the last
// report.
func (a *SyslogAdapter) reportDrops() {
	ticker := time.NewTicker(a.reportEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.logDropReport()
		case <-a.stopReport:
			return
		}
	}
}

// logDropReport logs the drops since the previous report, if any.
func (a *SyslogAdapter) logDropReport() {
	if msg := a.drops.takeReport(time.Now()); msg != "" && a.conf.ClientOptions.OnWarning != nil {
		a.conf.ClientOptions.OnWarning(msg)
	}
}

// maxMessageSize is the configured max_message_size, or the default.
func (a *SyslogAdapter) maxMessageSize() int {
	switch {
	case a.conf.MaxMessageSize == 0:
		return defaultMaxMessageSize
	case a.conf.MaxMessageSize > math.MaxInt32:
		return math.MaxInt32
	}
	return int(a.conf.MaxMessageSize)
}

func (a *SyslogAdapter) handleLine(line []byte, sender netip.Addr) {
	if len(line) == 0 {
		return
	}
	if a.filter.dropsLine(line) {
		a.drops.add(dropLine, sender)
		return
	}
	msg := &protocol.DataMessage{
		TextPayload: string(line),
		TimestampMs: uint64(time.Now().UnixNano() / int64(time.Millisecond)),
	}
	err := a.uspClient.Ship(msg, a.writeTimeout)
	if err == uspclient.ErrorBufferFull {
		a.conf.ClientOptions.OnWarning("stream falling behind")
		err = a.uspClient.Ship(msg, 1*time.Hour)
	}
	if err != nil {
		if err != uspclient.ErrorClosed {
			a.conf.ClientOptions.OnError(fmt.Errorf("Ship(): %v", err))
		}
	}
}
