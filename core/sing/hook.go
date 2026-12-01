package sing

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/InazumaV/V2bX/api/panel"
	"github.com/InazumaV/V2bX/common/format"
	"github.com/InazumaV/V2bX/common/rate"

	"github.com/InazumaV/V2bX/limiter"

	"github.com/InazumaV/V2bX/common/counter"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	N "github.com/sagernet/sing/common/network"
)

var _ adapter.ConnectionTracker = (*HookServer)(nil)

type HookServer struct {
	counter     sync.Map //map[string]*counter.TrafficCounter
	reporterMu  sync.RWMutex
	reporters   map[string]func(panel.SessionEvent)
	uidResolver func(tag, uuid string) (int, bool)
}

func (h *HookServer) SetSessionReporter(tag string, reporter func(panel.SessionEvent)) {
	h.reporterMu.Lock()
	defer h.reporterMu.Unlock()
	if h.reporters == nil {
		h.reporters = make(map[string]func(panel.SessionEvent))
	}
	if reporter == nil {
		delete(h.reporters, tag)
		return
	}
	h.reporters[tag] = reporter
}

func (h *HookServer) SetUserResolver(resolver func(tag, uuid string) (int, bool)) {
	h.reporterMu.Lock()
	h.uidResolver = resolver
	h.reporterMu.Unlock()
}

func (h *HookServer) sessionReporter(tag, uuid string) (int, func(panel.SessionEvent), bool) {
	h.reporterMu.RLock()
	defer h.reporterMu.RUnlock()
	reporter := h.reporters[tag]
	if reporter == nil || h.uidResolver == nil {
		return 0, nil, false
	}
	uid, ok := h.uidResolver(tag, uuid)
	return uid, reporter, ok && uid > 0
}

func sessionSource(addr string) string {
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

func sessionDestination(addr string) string {
	if addr == "" {
		return "unknown"
	}
	return addr
}

func (h *HookServer) ModeList() []string {
	return nil
}

func (h *HookServer) RoutedConnection(_ context.Context, conn net.Conn, m adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) net.Conn {
	l, err := limiter.GetLimiter(m.Inbound)
	if err != nil {
		log.Warn("get limiter for ", m.Inbound, " error: ", err)
		return conn
	}
	taguuid := format.UserTag(m.Inbound, m.User)
	ip := m.Source.Addr.String()
	if b, r := l.CheckLimit(taguuid, ip, true, true); r {
		conn.Close()
		log.Error("[", m.Inbound, "] ", "Limited ", m.User, " by ip or conn")
		return conn
	} else if b != nil {
		conn = rate.NewConnRateLimiter(conn, b)
	}
	if l != nil {
		destStr := m.Destination.AddrString()
		protocol := m.Protocol
		if l.CheckDomainRule(destStr) {
			log.Error(fmt.Sprintf(
				"User %s access domain %s reject by rule",
				m.User,
				destStr))
			conn.Close()
			return conn
		}
		if len(protocol) != 0 {
			if l.CheckProtocolRule(protocol) {
				log.Error(fmt.Sprintf(
					"User %s access protocol %s reject by rule",
					m.User,
					protocol))
				conn.Close()
				return conn
			}
		}
	}
	var t *counter.TrafficCounter
	if c, ok := h.counter.Load(m.Inbound); !ok {
		t = counter.NewTrafficCounter()
		h.counter.Store(m.Inbound, t)
	} else {
		t = c.(*counter.TrafficCounter)
	}
	uid, reporter, report := h.sessionReporter(m.Inbound, m.User)
	started := time.Now()
	destination := sessionDestination(m.Destination.AddrString())
	protocol := m.Protocol
	conn = counter.NewSessionConn(conn, t.GetCounter(m.User), func(up, down int64) {
		if !report {
			return
		}
		event := panel.SessionEvent{
			EventID: panel.NewSessionEventID(), UserID: uid,
			StartedAtMS: started.UnixMilli(), EndedAtMS: time.Now().UnixMilli(),
			SourceIP: sessionSource(m.Source.Addr.String()), Destination: destination,
			Protocol: protocol, Network: "tcp", UploadBytes: up, DownloadBytes: down,
		}
		reporter(event)
	})
	return conn
}

func (h *HookServer) RoutedPacketConnection(_ context.Context, conn N.PacketConn, m adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) N.PacketConn {
	l, err := limiter.GetLimiter(m.Inbound)
	if err != nil {
		log.Warn("get limiter for ", m.Inbound, " error: ", err)
		return conn
	}
	ip := m.Source.Addr.String()
	taguuid := format.UserTag(m.Inbound, m.User)
	if b, r := l.CheckLimit(taguuid, ip, false, false); r {
		conn.Close()
		log.Error("[", m.Inbound, "] ", "Limited ", m.User, " by ip or conn")
		return conn
	} else if b != nil {
		//conn = rate.NewPacketConnCounter(conn, b)
	}
	if l != nil {
		destStr := m.Destination.AddrString()
		protocol := m.Destination.Network()
		if l.CheckDomainRule(destStr) {
			log.Error(fmt.Sprintf(
				"User %s access domain %s reject by rule",
				m.User,
				destStr))
			conn.Close()
			return conn
		}
		if len(protocol) != 0 {
			if l.CheckProtocolRule(protocol) {
				log.Error(fmt.Sprintf(
					"User %s access protocol %s reject by rule",
					m.User,
					protocol))
				conn.Close()
				return conn
			}
		}
	}
	var t *counter.TrafficCounter
	if c, ok := h.counter.Load(m.Inbound); !ok {
		t = counter.NewTrafficCounter()
		h.counter.Store(m.Inbound, t)
	} else {
		t = c.(*counter.TrafficCounter)
	}
	uid, reporter, report := h.sessionReporter(m.Inbound, m.User)
	started := time.Now()
	destination := sessionDestination(m.Destination.AddrString())
	protocol := m.Protocol
	conn = counter.NewSessionPacketConn(conn, t.GetCounter(m.User), func(up, down int64) {
		if !report {
			return
		}
		event := panel.SessionEvent{
			EventID: panel.NewSessionEventID(), UserID: uid,
			StartedAtMS: started.UnixMilli(), EndedAtMS: time.Now().UnixMilli(),
			SourceIP: sessionSource(m.Source.Addr.String()), Destination: destination,
			Protocol: protocol, Network: "udp", UploadBytes: up, DownloadBytes: down,
		}
		reporter(event)
	})
	return conn
}
