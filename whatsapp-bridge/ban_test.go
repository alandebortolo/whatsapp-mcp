package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

func TestBanInfoGuardaELimpa(t *testing.T) {
	clearBan()
	if banInfo() != nil {
		t.Fatal("sem restrição tinha que ser nil")
	}
	noteBan(&events.TemporaryBan{Code: events.TempBanSentTooManySameMessage, Expire: 2 * time.Hour})
	b := banInfo()
	if b == nil || b["code"] != 104 || b["expire_s"] != 7200 {
		t.Fatalf("restrição não guardada: %v", b)
	}
	clearBan()
	if banInfo() != nil {
		t.Fatal("conectou de novo: a restrição tinha que sumir")
	}
}
