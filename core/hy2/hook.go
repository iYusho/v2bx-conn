package hy2

import (
	"fmt"
	"sync"
	"time"

	"github.com/InazumaV/V2bX/api/panel"
	"github.com/InazumaV/V2bX/common/counter"
	"github.com/InazumaV/V2bX/common/format"
	"github.com/InazumaV/V2bX/limiter"
	"github.com/apernet/hysteria/core/v2/server"
	"go.uber.org/zap"
)

var _ server.TrafficLogger = (*HookServer)(nil)

type HookServer struct {
	Tag                   string
	logger                *zap.Logger
	Counter               sync.Map
	ReportMinTrafficBytes int64
	reporterMu            sync.RWMutex
	reporter              func(panel.SessionEvent)
	uidResolver           func(uuid string) (int, bool)
	sources               map[string]string
	streams               map[server.HyStream]*server.StreamStats
	udpSessions           map[string]udpSession
}

type udpSession struct {
	userID      string
	started     time.Time
	sourceIP    string
	destination string
}

func (h *HookServer) SetSessionReporter(reporter func(panel.SessionEvent)) {
	h.reporterMu.Lock()
	h.reporter = reporter
	h.reporterMu.Unlock()
}

func (h *HookServer) SetUserResolver(resolver func(uuid string) (int, bool)) {
	h.reporterMu.Lock()
	h.uidResolver = resolver
	h.reporterMu.Unlock()
}

func (h *HookServer) SetSource(id, source string) {
	h.reporterMu.Lock()
	if h.sources == nil {
		h.sources = make(map[string]string)
	}
	h.sources[id] = source
	h.reporterMu.Unlock()
}

func (h *HookServer) DeleteSource(id string) {
	h.reporterMu.Lock()
	delete(h.sources, id)
	h.reporterMu.Unlock()
}

func udpSessionKey(id string, sessionID uint32) string {
	return fmt.Sprintf("%s:%d", id, sessionID)
}

func (h *HookServer) StartUDPSession(id string, sessionID uint32, sourceIP, destination string) {
	h.reporterMu.Lock()
	if h.udpSessions == nil {
		h.udpSessions = make(map[string]udpSession)
	}
	h.udpSessions[udpSessionKey(id, sessionID)] = udpSession{
		userID: id, started: time.Now(), sourceIP: sourceIP, destination: destination,
	}
	h.reporterMu.Unlock()
}

func (h *HookServer) EndUDPSession(id string, sessionID uint32) {
	h.reporterMu.Lock()
	s, ok := h.udpSessions[udpSessionKey(id, sessionID)]
	delete(h.udpSessions, udpSessionKey(id, sessionID))
	reporter := h.reporter
	resolver := h.uidResolver
	h.reporterMu.Unlock()
	if !ok || reporter == nil || resolver == nil || s.destination == "" {
		return
	}
	uid, ok := resolver(s.userID)
	if !ok || uid <= 0 {
		return
	}
	ended := time.Now()
	reporter(panel.SessionEvent{
		EventID: panel.NewSessionEventID(), UserID: uid,
		StartedAtMS: s.started.UnixMilli(), EndedAtMS: ended.UnixMilli(),
		SourceIP: s.sourceIP, Destination: s.destination, Network: "udp",
	})
}

func (h *HookServer) TraceStream(stream server.HyStream, stats *server.StreamStats) {
	h.reporterMu.Lock()
	if h.streams == nil {
		h.streams = make(map[server.HyStream]*server.StreamStats)
	}
	h.streams[stream] = stats
	h.reporterMu.Unlock()
}

func (h *HookServer) UntraceStream(stream server.HyStream) {
	h.reporterMu.Lock()
	stats := h.streams[stream]
	delete(h.streams, stream)
	reporter := h.reporter
	resolver := h.uidResolver
	source := ""
	if stats != nil {
		source = h.sources[stats.AuthID]
	}
	h.reporterMu.Unlock()
	if stats == nil || reporter == nil || resolver == nil {
		return
	}
	uid, ok := resolver(stats.AuthID)
	destination := stats.ReqAddr.Load()
	if hooked := stats.HookedReqAddr.Load(); hooked != "" {
		destination = hooked
	}
	if !ok || uid <= 0 || destination == "" {
		return
	}
	ended := time.Now()
	started := stats.InitialTime
	if started.IsZero() {
		started = ended
	}
	reporter(panel.SessionEvent{
		EventID: panel.NewSessionEventID(), UserID: uid,
		StartedAtMS: started.UnixMilli(), EndedAtMS: ended.UnixMilli(),
		SourceIP: source, Destination: destination, Network: "tcp",
		UploadBytes: int64(stats.Tx.Load()), DownloadBytes: int64(stats.Rx.Load()),
	})
}

func (h *HookServer) LogTraffic(id string, tx, rx uint64) (ok bool) {
	var c interface{}
	var exists bool

	limiterinfo, err := limiter.GetLimiter(h.Tag)
	if err != nil {
		h.logger.Error("Get limiter error", zap.String("tag", h.Tag), zap.Error(err))
		return false
	}

	userLimit, ok := limiterinfo.UserLimitInfo.Load(format.UserTag(h.Tag, id))
	if ok {
		userlimitInfo := userLimit.(*limiter.UserLimitInfo)
		if userlimitInfo.OverLimit {
			userlimitInfo.OverLimit = false
			return false
		}
	}

	if c, exists = h.Counter.Load(h.Tag); !exists {
		c = counter.NewTrafficCounter()
		h.Counter.Store(h.Tag, c)
	}

	if tc, ok := c.(*counter.TrafficCounter); ok {
		tc.Rx(id, int(rx))
		tc.Tx(id, int(tx))
		return true
	}

	return false
}

func (s *HookServer) LogOnlineState(id string, online bool) {
}
