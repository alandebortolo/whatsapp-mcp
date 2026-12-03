package main

// Archive/read flags are WhatsApp app state, not a Clauditor-only hidden list.
// Mirror events in messages.db for the Python reader; preserve independent flags
// and timestamps so stale full-sync events cannot undo a newer incoming message.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func migrateArchive(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS wa_chat_state (
 chat_jid TEXT PRIMARY KEY, archived INTEGER NOT NULL DEFAULT 0,
 marked_unread INTEGER NOT NULL DEFAULT 0, archive_ts INTEGER NOT NULL DEFAULT 0,
 unread_ts INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS wa_chat_settings (
 key TEXT PRIMARY KEY, value INTEGER NOT NULL, updated_at INTEGER NOT NULL);`)
	return err
}

func (s *MessageStore) setArchive(jid string, value bool, ts time.Time) error {
	_, err := s.db.Exec(`INSERT INTO wa_chat_state(chat_jid,archived,archive_ts) VALUES(?,?,?)
 ON CONFLICT(chat_jid) DO UPDATE SET archived=excluded.archived,archive_ts=excluded.archive_ts
 WHERE excluded.archive_ts>=wa_chat_state.archive_ts`, jid, value, ts.Unix())
	return err
}

func (s *MessageStore) setMarkedUnread(jid string, value bool, ts time.Time) error {
	_, err := s.db.Exec(`INSERT INTO wa_chat_state(chat_jid,marked_unread,unread_ts) VALUES(?,?,?)
 ON CONFLICT(chat_jid) DO UPDATE SET marked_unread=excluded.marked_unread,unread_ts=excluded.unread_ts
 WHERE excluded.unread_ts>=wa_chat_state.unread_ts`, jid, value, ts.Unix())
	return err
}

func (s *MessageStore) keepArchived() (bool, error) {
	var value bool
	err := s.db.QueryRow(`SELECT value FROM wa_chat_settings WHERE key='keep_archived'`).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	return value, err
}

func (s *MessageStore) archiveIncoming(jid string, ts time.Time, fromMe bool) error {
	if fromMe {
		return nil
	}
	keep, err := s.keepArchived()
	if err != nil {
		return err
	}
	if keep {
		return nil
	}
	// This also seeds an explicit false over archives previously held only by the
	// SDK's ChatSettings. Historical/replayed messages never overwrite newer state.
	return s.setArchive(jid, false, ts)
}

func applyArchiveEvent(s *MessageStore, resolve func(types.JID) types.JID, evt interface{}) (bool, error) {
	switch v := evt.(type) {
	case *events.DeleteForMe:
		// Enabling full-sync events for archive must not make the existing
		// delete handler newly replay historical destructive actions.
		return v.FromFullSync, nil
	case *events.DeleteChat:
		return v.FromFullSync, nil
	case *events.Archive:
		jid := resolve(v.JID).String()
		if err := s.setArchive(jid, v.Action.GetArchived(), v.Timestamp); err != nil {
			return true, err
		}
		// Full-sync can arrive after history/messages: honor messages received later
		// than the archival action when the account allows automatic unarchive.
		if v.Action.GetArchived() {
			var latest time.Time
			err := s.db.QueryRow(`SELECT timestamp FROM messages WHERE chat_jid=? AND is_from_me=0 ORDER BY timestamp DESC LIMIT 1`, jid).Scan(&latest)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return true, err
			}
			if err == nil && latest.After(v.Timestamp) {
				return true, s.archiveIncoming(jid, latest, false)
			}
		}
		return true, nil
	case *events.MarkChatAsRead:
		return true, s.setMarkedUnread(resolve(v.JID).String(), !v.Action.GetRead(), v.Timestamp)
	case *events.UnarchiveChatsSetting:
		_, err := s.db.Exec(`INSERT INTO wa_chat_settings(key,value,updated_at) VALUES('keep_archived',?,?)
  ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at
  WHERE excluded.updated_at>=wa_chat_settings.updated_at`, !v.Action.GetUnarchiveChats(), v.Timestamp.Unix())
		return true, err
	}
	return false, nil
}

// Older installations already synced regular_low before this mirror existed.
// Fetch its snapshot once to recover keep-archived and explicit unread state.
func bootstrapArchive(client *whatsmeow.Client, s *MessageStore) error {
	var done bool
	err := s.db.QueryRow(`SELECT value FROM wa_chat_settings WHERE key='archive_bootstrapped'`).Scan(&done)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if done {
		return nil
	}
	if err := client.FetchAppState(context.Background(), appstate.WAPatchRegularLow, true, false); err != nil {
		return fmt.Errorf("archive initial sync: %w", err)
	}
	_, err = s.db.Exec(`INSERT OR REPLACE INTO wa_chat_settings(key,value,updated_at) VALUES('archive_bootstrapped',1,?)`, time.Now().Unix())
	return err
}

func archivePatch(s *MessageStore, chat types.JID, archive *bool, unread bool) appstate.PatchInfo {
	var key *waCommon.MessageKey
	var lastTS time.Time
	if id, fromMe, sender, ts, ok := s.lastMessage(chat.String()); ok {
		lastTS = ts
		key = &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(fromMe), ID: proto.String(id)}
		if p := targetSenderJID(chat, fromMe, sender); chat.Server == types.GroupServer && !p.IsEmpty() {
			key.Participant = proto.String(p.String())
		}
	}
	if archive != nil {
		return appstate.BuildArchive(chat, *archive, lastTS, key)
	}
	return appstate.BuildMarkChatAsRead(chat, !unread, lastTS, key)
}

func registerArchiveRoutes(mux *http.ServeMux, client *whatsmeow.Client, s *MessageStore) {
	registerArchiveHandlers(mux, s, func(j types.JID) types.JID { return resolveJID(client, j) }, func(p appstate.PatchInfo) error {
		if !client.IsConnected() {
			return errors.New("not connected to WhatsApp")
		}
		return sendAppStateHealing(client, p)
	})
}

func registerArchiveHandlers(mux *http.ServeMux, s *MessageStore, resolve func(types.JID) types.JID, send func(appstate.PatchInfo) error) {
	reply := func(w http.ResponseWriter, status int, body interface{}) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(body)
	}
	failure := func(w http.ResponseWriter, status int, err error) {
		reply(w, status, SendMessageResponse{Success: false, Message: err.Error()})
	}
	mux.HandleFunc("/api/chat/archive/settings", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			failure(w, 405, errors.New("method not allowed"))
			return
		}
		keep, err := s.keepArchived()
		if err != nil {
			failure(w, 500, err)
			return
		}
		reply(w, 200, map[string]interface{}{"success": true, "keep_archived": keep})
	})
	for _, path := range []string{"/api/chat/archive", "/api/chat/unread"} {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				failure(w, 405, errors.New("method not allowed"))
				return
			}
			var req struct {
				Chat    string `json:"chat"`
				Archive *bool  `json:"archive"`
				Unread  *bool  `json:"unread"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
				failure(w, 400, err)
				return
			}
			chat, err := parseRecipientJID(req.Chat)
			if err != nil || req.Chat == "" || (chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer && chat.Server != types.GroupServer) {
				failure(w, 400, errors.New("invalid chat jid"))
				return
			}
			chat = resolve(chat)
			isArchive := r.URL.Path == "/api/chat/archive"
			if isArchive && req.Archive == nil {
				failure(w, 400, errors.New("archive boolean is required"))
				return
			}
			if !isArchive {
				req.Archive = nil
			}
			unread := req.Unread == nil || *req.Unread
			if err := send(archivePatch(s, chat, req.Archive, unread)); err != nil {
				failure(w, 502, fmt.Errorf("WhatsApp app state: %w", err))
				return
			}
			now := time.Now()
			if isArchive {
				err = s.setArchive(chat.String(), *req.Archive, now)
			} else {
				err = s.setMarkedUnread(chat.String(), unread, now)
			}
			if err != nil {
				failure(w, 500, fmt.Errorf("WhatsApp updated, local state failed: %w", err))
				return
			}
			reply(w, 200, map[string]interface{}{"success": true, "chat": chat.String(), "message": "chat state updated"})
		})
	}
}

// Keep the SDK store consistent when an incoming message implicitly unarchives.
// No app state write is needed: this is the account's already-synced policy.
func handleArchiveIncoming(client *whatsmeow.Client, s *MessageStore, chat types.JID, msg *events.Message) error {
	if err := s.archiveIncoming(chat.String(), msg.Info.Timestamp, msg.Info.IsFromMe); err != nil {
		return err
	}
	keep, err := s.keepArchived()
	if err != nil || keep || msg.Info.IsFromMe {
		return err
	}
	var archived bool
	if err = s.db.QueryRow(`SELECT archived FROM wa_chat_state WHERE chat_jid=?`, chat.String()).Scan(&archived); err != nil {
		return err
	}
	if !archived {
		return client.Store.ChatSettings.PutArchived(context.Background(), msg.Info.Chat, false)
	}
	return nil
}
