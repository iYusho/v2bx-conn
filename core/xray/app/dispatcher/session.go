package dispatcher

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/InazumaV/V2bX/api/panel"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
)

type sessionTracker struct {
	started     time.Time
	userID      int
	reporter    func(panel.SessionEvent)
	sourceIP    string
	network     string
	destination string
	protocol    string
	upload      atomic.Int64
	download    atomic.Int64
	once        sync.Once
}

func makeSessionTracker(ctx context.Context, network xnet.Network, resolver func(tag, email string) (int, bool), reporter func(panel.SessionEvent)) *sessionTracker {
	inbound := session.InboundFromContext(ctx)
	if inbound == nil || inbound.User == nil || resolver == nil || reporter == nil {
		return nil
	}
	uid, ok := resolver(inbound.Tag, inbound.User.Email)
	if !ok || uid <= 0 {
		return nil
	}
	networkName := "tcp"
	if network == xnet.Network_UDP {
		networkName = "udp"
	}
	source := ""
	if inbound.Source.IsValid() {
		source = inbound.Source.Address.IP().String()
	}
	return &sessionTracker{
		started: time.Now(), userID: uid, reporter: reporter,
		sourceIP: source, network: networkName,
	}
}

func (t *sessionTracker) setTarget(destination xnet.Destination, protocol string) {
	if t == nil {
		return
	}
	if destination.IsValid() {
		t.destination = destination.String()
	}
	if protocol != "" {
		t.protocol = protocol
	}
}

func (t *sessionTracker) addUpload(n int) {
	if t != nil && n > 0 {
		t.upload.Add(int64(n))
	}
}

func (t *sessionTracker) addDownload(n int) {
	if t != nil && n > 0 {
		t.download.Add(int64(n))
	}
}

func (t *sessionTracker) finish() {
	if t == nil {
		return
	}
	t.once.Do(func() {
		if t.destination == "" {
			return
		}
		now := time.Now()
		t.reporter(panel.SessionEvent{
			EventID: panel.NewSessionEventID(), UserID: t.userID,
			StartedAtMS: t.started.UnixMilli(), EndedAtMS: now.UnixMilli(),
			SourceIP: t.sourceIP, Destination: t.destination,
			Protocol: t.protocol, Network: t.network,
			UploadBytes: t.upload.Load(), DownloadBytes: t.download.Load(),
		})
	})
}

type sessionReader struct {
	buf.Reader
	timeout buf.TimeoutReader
	tracker *sessionTracker
}

func (r *sessionReader) Interrupt() {
	common.Interrupt(r.Reader)
}

func (r *sessionReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.Reader.ReadMultiBuffer()
	if mb != nil {
		r.tracker.addUpload(int(mb.Len()))
	}
	return mb, err
}

func (r *sessionReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	if r.timeout == nil {
		return r.ReadMultiBuffer()
	}
	mb, err := r.timeout.ReadMultiBufferTimeout(timeout)
	if mb != nil {
		r.tracker.addUpload(int(mb.Len()))
	}
	return mb, err
}

type sessionWriter struct {
	buf.Writer
	tracker *sessionTracker
}

func (w *sessionWriter) Close() error {
	return common.Close(w.Writer)
}

func (w *sessionWriter) Interrupt() {
	common.Interrupt(w.Writer)
}

func (w *sessionWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	err := w.Writer.WriteMultiBuffer(mb)
	if err == nil {
		w.tracker.addDownload(int(mb.Len()))
	}
	return err
}

func wrapSessionLink(link *transport.Link, tracker *sessionTracker) {
	if link == nil || tracker == nil {
		return
	}
	var timeout buf.TimeoutReader
	if r, ok := link.Reader.(buf.TimeoutReader); ok {
		timeout = r
	}
	link.Reader = &sessionReader{Reader: link.Reader, timeout: timeout, tracker: tracker}
	link.Writer = &sessionWriter{Writer: link.Writer, tracker: tracker}
}
