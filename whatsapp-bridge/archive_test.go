package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func archiveStore(t *testing.T) *MessageStore {
	t.Helper()
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestArchiveHTTPAndFailure(t *testing.T) {
	s := archiveStore(t)
	var patches []appstate.PatchInfo
	fail := false
	mux := http.NewServeMux()
	registerArchiveHandlers(mux, s, func(j types.JID) types.JID { return j }, func(p appstate.PatchInfo) error {
		if fail {
			return errors.New("offline")
		}
		patches = append(patches, p)
		return nil
	})
	call := func(path, body string) int {
		r := httptest.NewRecorder()
		mux.ServeHTTP(r, httptest.NewRequest("POST", path, strings.NewReader(body)))
		return r.Code
	}
	if got := call("/api/chat/archive", `{"chat":"15550001111@s.whatsapp.net","archive":true}`); got != 200 {
		t.Fatal(got)
	}
	if !patches[0].Mutations[0].Value.GetArchiveChatAction().GetArchived() {
		t.Fatal("not an archive patch")
	}
	var archived int
	if err := s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", "15550001111@s.whatsapp.net").Scan(&archived); err != nil || archived != 1 {
		t.Fatal(archived, err)
	}
	fail = true
	if got := call("/api/chat/archive", `{"chat":"15550001111@s.whatsapp.net","archive":false}`); got != 502 {
		t.Fatal(got)
	}
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", "15550001111@s.whatsapp.net").Scan(&archived)
	if archived != 1 {
		t.Fatal("failed remote action changed local archive")
	}
	fail = false
	if got := call("/api/chat/unread", `{"chat":"15550001111@s.whatsapp.net"}`); got != 200 {
		t.Fatal(got)
	}
	if patches[1].Mutations[0].Value.GetMarkChatAsReadAction().GetRead() {
		t.Fatal("must mark unread")
	}
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", "15550001111@s.whatsapp.net").Scan(&archived)
	if archived != 1 {
		t.Fatal("marking unread lost archive")
	}
	if got := call("/api/chat/unread", `{"chat":"15550001111@s.whatsapp.net","unread":false}`); got != 200 {
		t.Fatal(got)
	}
	if !patches[2].Mutations[0].Value.GetMarkChatAsReadAction().GetRead() {
		t.Fatal("opening must clear explicit unread remotely")
	}
	if got := call("/api/chat/archive", `{"chat":"15550001111@s.whatsapp.net","archive":false}`); got != 200 {
		t.Fatal(got)
	}
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", "15550001111@s.whatsapp.net").Scan(&archived)
	if archived != 0 {
		t.Fatal("unarchive did not persist")
	}
	if got := call("/api/chat/archive", `{"chat":"15550001111@s.whatsapp.net"}`); got != 400 {
		t.Fatal(got)
	}
	if got := call("/api/chat/archive", `{"chat":"status@broadcast","archive":true}`); got != 400 {
		t.Fatal(got)
	}
}

func TestArchiveSyncAndIncoming(t *testing.T) {
	s := archiveStore(t)
	j := types.NewJID("15550001111", types.DefaultUserServer)
	resolve := func(j types.JID) types.JID { return j }
	ts := time.Unix(200, 0)
	_, err := applyArchiveEvent(s, resolve, &events.Archive{JID: j, Timestamp: ts, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.archiveIncoming(j.String(), time.Unix(201, 0), false); err != nil {
		t.Fatal(err)
	}
	var archived int
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&archived)
	if archived != 1 {
		t.Fatal("default keeps archived")
	}
	_, err = applyArchiveEvent(s, resolve, &events.UnarchiveChatsSetting{Timestamp: ts, Action: &waSyncAction.UnarchiveChatsSetting{UnarchiveChats: proto.Bool(true)}})
	if err != nil {
		t.Fatal(err)
	}
	s.archiveIncoming(j.String(), time.Unix(199, 0), false)
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&archived)
	if archived != 1 {
		t.Fatal("old messages must not reopen archive")
	}
	s.archiveIncoming(j.String(), time.Unix(201, 0), true)
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&archived)
	if archived != 1 {
		t.Fatal("own messages must not reopen archive")
	}
	s.archiveIncoming(j.String(), time.Unix(201, 0), false)
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&archived)
	if archived != 0 {
		t.Fatal("incoming must reopen when keep disabled")
	}
	_, err = applyArchiveEvent(s, resolve, &events.Archive{JID: j, Timestamp: ts, FromFullSync: true, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	if err != nil {
		t.Fatal(err)
	}
	s.db.QueryRow("SELECT archived FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&archived)
	if archived != 0 {
		t.Fatal("stale full sync rearchived a newer incoming message")
	}
	_, err = applyArchiveEvent(s, resolve, &events.MarkChatAsRead{JID: j, Timestamp: ts, Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(false)}})
	if err != nil {
		t.Fatal(err)
	}
	var unread int
	s.db.QueryRow("SELECT marked_unread FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&unread)
	if unread != 1 {
		t.Fatal("unread event not stored")
	}
	_, err = applyArchiveEvent(s, resolve, &events.MarkChatAsRead{JID: j, Timestamp: time.Unix(202, 0), Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(true)}})
	if err != nil {
		t.Fatal(err)
	}
	s.db.QueryRow("SELECT marked_unread FROM wa_chat_state WHERE chat_jid=?", j.String()).Scan(&unread)
	if unread != 0 {
		t.Fatal("read event must clear unread")
	}
}

func TestArchiveFullSyncDoesNotReplayDeletes(t *testing.T) {
	s := archiveStore(t)
	resolve := func(j types.JID) types.JID { return j }
	for _, evt := range []interface{}{&events.DeleteForMe{FromFullSync: true}, &events.DeleteChat{FromFullSync: true}} {
		handled, err := applyArchiveEvent(s, resolve, evt)
		if !handled || err != nil {
			t.Fatal("historical delete escaped archive filter", err)
		}
	}
	handled, err := applyArchiveEvent(s, resolve, &events.DeleteChat{})
	if handled || err != nil {
		t.Fatal("live delete must still reach its existing handler", err)
	}
}

func TestArchivePatchCarriesLatestGroupMessage(t *testing.T) {
	s := archiveStore(t)
	j := types.NewJID("1555000-123", types.GroupServer)
	s.StoreChat(j.String(), "fixture", time.Unix(10, 0))
	_, err := s.db.Exec(`INSERT INTO messages(id,chat_jid,sender,timestamp,is_from_me) VALUES(?,?,?,?,?)`, "latest", j.String(), "15550002222", time.Unix(10, 0), false)
	if err != nil {
		t.Fatal(err)
	}
	p := archivePatch(s, j, proto.Bool(true), false)
	r := p.Mutations[0].Value.GetArchiveChatAction().GetMessageRange()
	if r.GetLastMessageTimestamp() != 10 || len(r.GetMessages()) != 1 {
		t.Fatalf("missing range: %v", r)
	}
	key := r.GetMessages()[0].GetKey()
	if key.GetID() != "latest" || key.GetParticipant() != "15550002222@s.whatsapp.net" {
		t.Fatalf("bad key: %v", key)
	}
}
