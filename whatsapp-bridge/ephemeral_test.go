package main

import (
	"context"
	"errors"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEphemeralOnceNeverReopens(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.markViewOnce("chat", "one"); err != nil {
		t.Fatal(err)
	}
	fetches := 0
	fetch := func(context.Context) ([]byte, string, error) { fetches++; return []byte("photo"), "image/jpeg", nil }
	b, _, err := s.openViewOnce(context.Background(), "chat", "one", fetch)
	if err != nil || string(b) != "photo" {
		t.Fatalf("open: %q %v", b, err)
	}
	if err = s.markViewOnce("chat", "one"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.openViewOnce(context.Background(), "chat", "one", fetch); !errors.Is(err, errViewOnceOpened) {
		t.Fatalf("reopened: %v", err)
	}
	if fetches != 1 {
		t.Fatalf("downloads=%d", fetches)
	}
	if _, _, _, _, err = downloadMedia(nil, s, "one", "chat"); err == nil {
		t.Fatal("ordinary download allowed")
	}
}

func TestEphemeralConcurrentOpenAndHTTP(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.markViewOnce("chat", "one")
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := s.openViewOnce(context.Background(), "chat", "one", func(context.Context) ([]byte, string, error) { return []byte("once"), "image/jpeg", nil })
			if err == nil {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("opened %d times", winners.Load())
	}
	mux := http.NewServeMux()
	registerEphemeralRoutes(mux, nil, s)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/api/view_once/open", "", 405},
		{"POST", "/api/view_once/open", `{"chat_jid":"chat","message_id":"one"}`, 410},
		{"POST", "/api/disappearing", `{"recipient":"1@s.whatsapp.net","seconds":123}`, 400},
		{"GET", "/api/disappearing?recipient=1@s.whatsapp.net", "", 200},
	} {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rr.Code != tc.status {
			t.Fatalf("%s %d: %s", tc.path, rr.Code, rr.Body.String())
		}
	}
}

func TestEphemeralReceivedFlagsPrivacyAndExpiry(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now()
	chat := "1@s.whatsapp.net"
	s.StoreChat(chat, "QA", now)
	msg := &waProto.Message{ImageMessage: &waProto.ImageMessage{Caption: proto.String("secret"), ContextInfo: &waProto.ContextInfo{Expiration: proto.Uint32(86400), EphemeralSettingTimestamp: proto.Int64(now.Unix())}}}
	ev := &events.Message{IsViewOnce: true, Message: msg, Info: types.MessageInfo{ID: "once", Timestamp: now}}
	if err = s.receiveEphemeral(chat, ev); err != nil {
		t.Fatal(err)
	}
	if err = s.StoreMessage("once", chat, "1", "secret", now, false, "image", "secret.jpg", "url", nil, nil, nil, 0, "", "", "secret"); err != nil {
		t.Fatal(err)
	}
	var content, filename, quoted string
	if err = s.db.QueryRow(`SELECT content,filename,quoted_text FROM messages WHERE id='once'`).Scan(&content, &filename, &quoted); err != nil {
		t.Fatal(err)
	}
	if content != "" || filename != "" || quoted != "" {
		t.Fatal("private caption leaked")
	}
	if seconds, _, err := s.disappearing(chat); err != nil || seconds != 86400 {
		t.Fatalf("timer %d %v", seconds, err)
	}
	dir := filepath.Join(s.storeDir, chat)
	os.MkdirAll(dir, 0700)
	path := filepath.Join(dir, "expire.jpg")
	os.WriteFile(path, []byte("photo"), 0600)
	s.StoreMessage("expired", chat, "1", "old", now, false, "image", "expire.jpg", "url", nil, nil, nil, 0, "", "", "")
	if err = s.recordExpiration(chat, "expired", msg, now.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err = s.checkNotExpired(chat, "expired"); err == nil {
		t.Fatal("expired allowed")
	}
	if err = s.purgeExpired(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expired media retained")
	}
	var count int
	s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE id='expired'`).Scan(&count)
	if count != 0 {
		t.Fatal("expired message retained")
	}
	if err = s.StoreMessage("expired", chat, "1", "replay", now, false, "image", "expire.jpg", "url", nil, nil, nil, 0, "", "", ""); err == nil {
		t.Fatal("history resurrected expired content")
	}
}

func TestEphemeralFetchFailureCanRetry(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.markViewOnce("chat", "one")
	_, _, err = s.openViewOnce(context.Background(), "chat", "one", func(context.Context) ([]byte, string, error) { return nil, "", errors.New("offline") })
	if err == nil {
		t.Fatal("failure hidden")
	}
	_, _, err = s.openViewOnce(context.Background(), "chat", "one", func(context.Context) ([]byte, string, error) { return []byte("ok"), "image/jpeg", nil })
	if err != nil {
		t.Fatal(err)
	}
}

func TestEphemeralReadReceiptAndLIDMerge(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	from, to := "123@lid", "1@s.whatsapp.net"
	s.StoreChat(from, "QA", time.Now())
	s.StoreChat(to, "QA", time.Now())
	s.markViewOnce(from, "one")
	if err = s.viewOnceReceipt(from, &events.Receipt{Type: types.ReceiptTypePlayedSelf, MessageIDs: []types.MessageID{"one"}}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.MergeChat(from, to); err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.openViewOnce(context.Background(), to, "one", func(context.Context) ([]byte, string, error) {
		t.Fatal("download after receipt/LID merge")
		return nil, "", nil
	}); !errors.Is(err, errViewOnceOpened) {
		t.Fatal(err)
	}
}

func TestEphemeralQuoteCannotExposeProtectedContent(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	chat := "1@s.whatsapp.net"
	now := time.Now()
	if err := s.StoreChat(chat, "QA", now); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"normal", "expired", "once"} {
		if err := s.StoreMessage(id, chat, "1", "secret "+id, now, false, "", "", "", nil, nil, nil, 0, "", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec(`INSERT INTO message_expiration(chat_jid,message_id,expires_at) VALUES(?,?,?)`, chat, "expired", now.Unix()-1); err != nil {
		t.Fatal(err)
	}
	if err := s.markViewOnce(chat, "once"); err != nil {
		t.Fatal(err)
	}
	if _, _, text, ok := s.GetMessageQuote("normal", chat); !ok || text != "secret normal" {
		t.Fatalf("normal quote lost: %q %v", text, ok)
	}
	for _, id := range []string{"expired", "once"} {
		if _, _, text, ok := s.GetMessageQuote(id, chat); ok || text != "" {
			t.Fatalf("protected quote %s leaked: %q %v", id, text, ok)
		}
	}
}

func TestEphemeralTimerAndEnvelope(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, seconds := range []uint32{0, 86400, 604800, 7776000} {
		if err = s.setDisappearing("chat", seconds, time.Now().Unix()); err != nil {
			t.Fatal(err)
		}
		msg := &waProto.Message{Conversation: proto.String("text")}
		if err = s.prepareEphemeral("chat", msg, false); err != nil {
			t.Fatal(err)
		}
		if seconds > 0 && messageContextInfo(msg).GetExpiration() != seconds {
			t.Fatalf("timer missing: %v", msg)
		}
	}
	for _, msg := range []*waProto.Message{{ImageMessage: &waProto.ImageMessage{}}, {VideoMessage: &waProto.VideoMessage{}}, {AudioMessage: &waProto.AudioMessage{}}} {
		if err = s.prepareEphemeral("chat", msg, true); err != nil {
			t.Fatal(err)
		}
		if !isViewOnce(msg) {
			t.Fatal("view once missing")
		}
	}
	if err = s.prepareEphemeral("chat", &waProto.Message{Conversation: proto.String("text")}, true); err == nil {
		t.Fatal("text view once accepted")
	}
	if err = s.setDisappearing("chat", 123, time.Now().Unix()); err == nil {
		t.Fatal("invalid duration accepted")
	}
}
