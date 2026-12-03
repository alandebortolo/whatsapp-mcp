package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type blocklistFake struct {
	connected bool
	list      *types.Blocklist
	err       error
	jid       types.JID
	action    events.BlocklistChangeAction
	reads     int
}

func (f *blocklistFake) IsConnected() bool { return f.connected }
func (f *blocklistFake) GetBlocklist(context.Context, string) (*types.Blocklist, error) {
	f.reads++
	return f.list, f.err
}
func (f *blocklistFake) UpdateBlocklist(_ context.Context, j types.JID, a events.BlocklistChangeAction, _ string) (*types.Blocklist, error) {
	f.jid = j
	f.action = a
	return f.list, f.err
}
func blockRequest(f *blocklistFake, method, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	registerBlocklistRoutes(mux, f)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(method, "/api/blocklist", strings.NewReader(body)))
	return w
}
func TestBlocklistReadAndAliases(t *testing.T) {
	f := &blocklistFake{connected: true, list: &types.Blocklist{Items: []types.BlocklistItem{{PN: types.NewJID("5511999999999", types.DefaultUserServer), LID: types.NewJID("123456", types.HiddenUserServer)}}}}
	for i := 0; i < 2; i++ {
		w := blockRequest(f, "GET", "")
		var result struct {
			OK      bool     `json:"ok"`
			JIDs    []string `json:"jids"`
			Aliases []string `json:"aliases"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if w.Code != 200 || !result.OK || len(result.JIDs) != 1 || result.JIDs[0] != "5511999999999@s.whatsapp.net" || len(result.Aliases) != 2 {
			t.Fatalf("response %d %s", w.Code, w.Body)
		}
	}
	if f.reads != 2 {
		t.Fatal("GET must refresh remote state")
	}
}
func TestBlocklistUpdate(t *testing.T) {
	for _, action := range []string{"block", "unblock"} {
		f := &blocklistFake{connected: true, list: &types.Blocklist{}}
		w := blockRequest(f, "POST", `{"jid":"5511999999999@s.whatsapp.net","action":"`+action+`"}`)
		if w.Code != 200 || string(f.action) != action || f.jid.User != "5511999999999" {
			t.Fatalf("%d %s %+v", w.Code, w.Body, f)
		}
		if !strings.Contains(w.Body.String(), `"jids":[]`) {
			t.Fatal(w.Body)
		}
	}
}
func TestBlocklistRejectsInvalidRequests(t *testing.T) {
	for _, body := range []string{`{}`, `{"jid":"123@g.us","action":"block"}`, `{"jid":"123@broadcast","action":"block"}`, `{"jid":"abc@s.whatsapp.net","action":"block"}`, `{"jid":"123:1@s.whatsapp.net","action":"block"}`, `{"jid":"123@s.whatsapp.net","action":"report"}`, `{"jid":"123@s.whatsapp.net","action":"block"} {}`} {
		f := &blocklistFake{connected: true, list: &types.Blocklist{}}
		w := blockRequest(f, "POST", body)
		if w.Code != 400 || !f.jid.IsEmpty() {
			t.Fatalf("accepted %s: %d %s", body, w.Code, w.Body)
		}
	}
}
func TestBlocklistFailuresAreExplicit(t *testing.T) {
	for _, method := range []string{"GET", "POST"} {
		for _, f := range []*blocklistFake{{connected: false}, {connected: true, err: errors.New("upstream down")}, {connected: true}} {
			w := blockRequest(f, method, `{"jid":"123@s.whatsapp.net","action":"block"}`)
			if w.Code < 400 || !strings.Contains(w.Body.String(), `"ok":false`) {
				t.Fatalf("false success: %d %s", w.Code, w.Body)
			}
		}
	}
	f := &blocklistFake{connected: true, list: &types.Blocklist{}}
	if w := blockRequest(f, "DELETE", ""); w.Code != 405 {
		t.Fatal(w.Code)
	}
}
func TestBlocklistEvent(t *testing.T) {
	before := blocklistRevision.Load()
	if !handleBlocklistEvent(&events.Blocklist{Action: events.BlocklistActionModify}) {
		t.Fatal("event discarded")
	}
	if blocklistRevision.Load() != before+1 {
		t.Fatal("revision unchanged")
	}
	if handleBlocklistEvent(&events.Connected{}) {
		t.Fatal("swallowed other event")
	}
}
