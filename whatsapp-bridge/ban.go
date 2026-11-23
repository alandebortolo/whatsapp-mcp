package main

import (
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

// Restrição temporária da Meta (events.TemporaryBan, connect failure 402). Antes só o
// LoggedOut tinha caso: número restrito ficava mudo e ninguém sabia por quê. O /api/health
// expõe o motivo para o Clauditor avisar o dono (wa_bridge.merge).
var banState = struct {
	sync.Mutex
	code   int
	expire time.Duration
	at     time.Time
}{}

func noteBan(v *events.TemporaryBan) {
	banState.Lock()
	defer banState.Unlock()
	banState.code, banState.expire, banState.at = int(v.Code), v.Expire, time.Now()
}

// clearBan: conectou de novo, a restrição acabou.
func clearBan() {
	banState.Lock()
	defer banState.Unlock()
	banState.code, banState.expire, banState.at = 0, 0, time.Time{}
}

// banInfo: nil sem restrição; senão {code, expire_s, at} (at em unix).
func banInfo() map[string]interface{} {
	banState.Lock()
	defer banState.Unlock()
	if banState.at.IsZero() {
		return nil
	}
	return map[string]interface{}{
		"code":     banState.code,
		"expire_s": int(banState.expire.Seconds()),
		"at":       banState.at.Unix(),
	}
}
