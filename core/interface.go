package core

import (
	"github.com/InazumaV/V2bX/api/panel"
	"github.com/InazumaV/V2bX/conf"
)

type AddUsersParams struct {
	Tag   string
	Users []panel.UserInfo
	*panel.NodeInfo
}

// SessionReporter receives a completed proxy connection. Implementations may
// invoke it from connection goroutines, so callers must be concurrency-safe.
type SessionReporter func(panel.SessionEvent)

// SessionReportCore is implemented by cores that can expose connection audit
// records. It is intentionally separate from Core so third-party cores remain
// source-compatible.
type SessionReportCore interface {
	SetSessionReporter(tag string, reporter SessionReporter) error
}

type Core interface {
	Start() error
	Close() error
	AddNode(tag string, info *panel.NodeInfo, config *conf.Options) error
	DelNode(tag string) error
	AddUsers(p *AddUsersParams) (added int, err error)
	GetUserTrafficSlice(tag string, reset bool) ([]panel.UserTraffic, error)
	DelUsers(users []panel.UserInfo, tag string, info *panel.NodeInfo) error
	Protocols() []string
	Type() string
}
