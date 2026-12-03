package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

var errViewOnceOpened = errors.New("visualização única já aberta")

func mergeEphemeral(tx *sql.Tx, from, to string) error {
	for _, query := range []string{
		`INSERT INTO view_once_messages(chat_jid,message_id,opened) SELECT ?,message_id,opened FROM view_once_messages WHERE chat_jid=?
 ON CONFLICT(chat_jid,message_id) DO UPDATE SET opened=MAX(view_once_messages.opened,excluded.opened)`,
		`INSERT INTO message_expiration(chat_jid,message_id,expires_at) SELECT ?,message_id,expires_at FROM message_expiration WHERE chat_jid=?
 ON CONFLICT(chat_jid,message_id) DO UPDATE SET expires_at=MIN(message_expiration.expires_at,excluded.expires_at)`,
		`INSERT INTO chat_ephemeral(chat_jid,seconds,setting_ts) SELECT ?,seconds,setting_ts FROM chat_ephemeral WHERE chat_jid=?
 ON CONFLICT(chat_jid) DO UPDATE SET seconds=excluded.seconds,setting_ts=excluded.setting_ts WHERE excluded.setting_ts>=chat_ephemeral.setting_ts`,
	} {
		if _, err := tx.Exec(query, to, from); err != nil {
			return err
		}
	}
	return nil
}

func migrateEphemeral(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS view_once_messages (
 chat_jid TEXT NOT NULL, message_id TEXT NOT NULL, opened INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(chat_jid,message_id));
 CREATE TABLE IF NOT EXISTS chat_ephemeral (
 chat_jid TEXT PRIMARY KEY, seconds INTEGER NOT NULL, setting_ts INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS message_expiration (
 chat_jid TEXT NOT NULL,message_id TEXT NOT NULL,expires_at INTEGER NOT NULL,
 PRIMARY KEY(chat_jid,message_id));`)
	return err
}

func isViewOnce(msg *waProto.Message) bool {
	for i := 0; i < 8 && msg != nil; i++ {
		if msg.ViewOnceMessage != nil || msg.ViewOnceMessageV2 != nil || msg.ViewOnceMessageV2Extension != nil || msg.GetImageMessage().GetViewOnce() || msg.GetVideoMessage().GetViewOnce() || msg.GetAudioMessage().GetViewOnce() {
			return true
		}
		next := unwrapOnce(msg)
		if next == msg {
			break
		}
		msg = next
	}
	return false
}

func (s *MessageStore) markViewOnce(chat, id string) error {
	_, err := s.db.Exec(`INSERT OR IGNORE INTO view_once_messages(chat_jid,message_id) VALUES(?,?)`, chat, id)
	return err
}

func (s *MessageStore) viewOnceReceipt(chat string, ev *events.Receipt) error {
	if ev.Type != types.ReceiptTypePlayed && ev.Type != types.ReceiptTypePlayedSelf {
		return nil
	}
	for _, id := range ev.MessageIDs {
		if _, err := s.db.Exec(`UPDATE view_once_messages SET opened=1 WHERE chat_jid=? AND message_id=?`, chat, string(id)); err != nil {
			return err
		}
	}
	return nil
}

func (s *MessageStore) viewOnce(chat, id string) (bool, error) {
	var one int
	err := s.db.QueryRow(`SELECT 1 FROM view_once_messages WHERE chat_jid=? AND message_id=?`, chat, id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return one == 1, err
}

// Claim before downloading: simultaneous clients cannot consume the same message.
// A download failure releases the claim, because no plaintext was returned.
func (s *MessageStore) openViewOnce(ctx context.Context, chat, id string, fetch func(context.Context) ([]byte, string, error)) ([]byte, string, error) {
	if err := s.checkNotExpired(chat, id); err != nil {
		return nil, "", err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE view_once_messages SET opened=1 WHERE chat_jid=? AND message_id=? AND opened=0`, chat, id)
	if err != nil {
		return nil, "", err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return nil, "", err
	}
	if n != 1 {
		return nil, "", errViewOnceOpened
	}
	data, mime, err := fetch(ctx)
	if err != nil {
		if _, resetErr := s.db.Exec(`UPDATE view_once_messages SET opened=0 WHERE chat_jid=? AND message_id=?`, chat, id); resetErr != nil {
			return nil, "", fmt.Errorf("download: %w; release: %v", err, resetErr)
		}
		return nil, "", err
	}
	return data, mime, nil
}

func validDisappearing(seconds uint32) bool {
	return seconds == 0 || seconds == 86400 || seconds == 604800 || seconds == 7776000
}
func (s *MessageStore) setDisappearing(chat string, seconds uint32, ts int64) error {
	if !validDisappearing(seconds) {
		return errors.New("duração inválida")
	}
	_, err := s.db.Exec(`INSERT INTO chat_ephemeral(chat_jid,seconds,setting_ts) VALUES(?,?,?)
 ON CONFLICT(chat_jid) DO UPDATE SET seconds=excluded.seconds,setting_ts=excluded.setting_ts
 WHERE excluded.setting_ts>=chat_ephemeral.setting_ts`, chat, seconds, ts)
	return err
}
func (s *MessageStore) disappearing(chat string) (uint32, int64, error) {
	var seconds uint32
	var ts int64
	err := s.db.QueryRow(`SELECT seconds,setting_ts FROM chat_ephemeral WHERE chat_jid=?`, chat).Scan(&seconds, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return seconds, ts, err
}

func (s *MessageStore) prepareEphemeral(chat string, msg *waProto.Message, once bool) error {
	seconds, ts, err := s.disappearing(chat)
	if err != nil {
		return err
	}
	if seconds > 0 {
		if msg.Conversation != nil {
			msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{Text: msg.Conversation}
			msg.Conversation = nil
		}
		var ci **waProto.ContextInfo
		switch {
		case msg.ExtendedTextMessage != nil:
			ci = &msg.ExtendedTextMessage.ContextInfo
		case msg.ImageMessage != nil:
			ci = &msg.ImageMessage.ContextInfo
		case msg.VideoMessage != nil:
			ci = &msg.VideoMessage.ContextInfo
		case msg.AudioMessage != nil:
			ci = &msg.AudioMessage.ContextInfo
		case msg.DocumentMessage != nil:
			ci = &msg.DocumentMessage.ContextInfo
		case msg.StickerMessage != nil:
			ci = &msg.StickerMessage.ContextInfo
		case msg.LocationMessage != nil:
			ci = &msg.LocationMessage.ContextInfo
		case msg.ContactMessage != nil:
			ci = &msg.ContactMessage.ContextInfo
		case msg.PollCreationMessage != nil:
			ci = &msg.PollCreationMessage.ContextInfo
		case msg.PollCreationMessageV3 != nil:
			ci = &msg.PollCreationMessageV3.ContextInfo
		case msg.PollCreationMessageV2 != nil:
			ci = &msg.PollCreationMessageV2.ContextInfo
		}
		if ci != nil {
			if *ci == nil {
				*ci = &waProto.ContextInfo{}
			}
			(*ci).Expiration = proto.Uint32(seconds)
			(*ci).EphemeralSettingTimestamp = proto.Int64(ts)
		}
	}
	if once {
		switch {
		case msg.ImageMessage != nil:
			msg.ImageMessage.ViewOnce = proto.Bool(true)
		case msg.VideoMessage != nil:
			msg.VideoMessage.ViewOnce = proto.Bool(true)
		case msg.AudioMessage != nil:
			msg.AudioMessage.ViewOnce = proto.Bool(true)
		default:
			return errors.New("visualização única exige foto, vídeo ou áudio")
		}
		inner := proto.Clone(msg).(*waProto.Message)
		*msg = waProto.Message{}
		if inner.AudioMessage != nil {
			msg.ViewOnceMessageV2Extension = &waProto.FutureProofMessage{Message: inner}
		} else {
			msg.ViewOnceMessageV2 = &waProto.FutureProofMessage{Message: inner}
		}
	}
	return nil
}

func (s *MessageStore) receiveEphemeral(chat string, ev *events.Message) error {
	if err := s.recordExpiration(chat, ev.Info.ID, ev.Message, ev.Info.Timestamp); err != nil {
		return err
	}
	if ev.IsViewOnce || isViewOnce(ev.Message) || isViewOnce(ev.RawMessage) {
		if err := s.markViewOnce(chat, ev.Info.ID); err != nil {
			return err
		}
	}
	pm := unwrapMessage(ev.Message).GetProtocolMessage()
	if pm != nil && pm.GetType() == waProto.ProtocolMessage_EPHEMERAL_SETTING {
		ts := pm.GetEphemeralSettingTimestamp()
		if ts == 0 {
			ts = ev.Info.Timestamp.Unix()
		}
		return s.setDisappearing(chat, pm.GetEphemeralExpiration(), ts)
	}
	ci := messageContextInfo(unwrapMessage(ev.Message))
	if ci.GetExpiration() > 0 && ci.GetEphemeralSettingTimestamp() > 0 {
		return s.setDisappearing(chat, ci.GetExpiration(), ci.GetEphemeralSettingTimestamp())
	}
	return nil
}

func (s *MessageStore) recordExpiration(chat, id string, msg *waProto.Message, ts time.Time) error {
	seconds := messageContextInfo(msg).GetExpiration()
	if seconds == 0 {
		return nil
	}
	_, err := s.db.Exec(`INSERT INTO message_expiration(chat_jid,message_id,expires_at) VALUES(?,?,?)
 ON CONFLICT(chat_jid,message_id) DO UPDATE SET expires_at=MIN(message_expiration.expires_at,excluded.expires_at)`, chat, id, ts.Unix()+int64(seconds))
	return err
}
func (s *MessageStore) checkNotExpired(chat, id string) error {
	var expiry int64
	err := s.db.QueryRow(`SELECT expires_at FROM message_expiration WHERE chat_jid=? AND message_id=?`, chat, id).Scan(&expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if expiry <= time.Now().Unix() {
		return errors.New("mensagem temporária expirada")
	}
	return nil
}

// Retain the expiry tombstone so a history replay cannot resurrect deleted content.
func (s *MessageStore) purgeExpired() error {
	rows, err := s.db.Query(`SELECT m.chat_jid,m.id,IFNULL(m.filename,''),m.file_sha256 FROM messages m
 JOIN message_expiration e ON e.chat_jid=m.chat_jid AND e.message_id=m.id WHERE e.expires_at<=?`, time.Now().Unix())
	if err != nil {
		return err
	}
	type expired struct {
		chat, id, filename string
		sha                []byte
	}
	var items []expired
	for rows.Next() {
		var item expired
		if err = rows.Scan(&item.chat, &item.id, &item.filename, &item.sha); err != nil {
			rows.Close()
			return err
		}
		items = append(items, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.filename != "" {
			dir := filepath.Join(s.storeDir, strings.ReplaceAll(item.chat, ":", "_"))
			path := mediaLocalPath(dir, filepath.Base(item.filename), item.id, item.sha)
			if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("purge expired media: %w", err)
			}
		}
		if _, err = s.db.Exec(`DELETE FROM messages WHERE chat_jid=? AND id=?`, item.chat, item.id); err != nil {
			return err
		}
	}
	return nil
}

func registerEphemeralRoutes(mux *http.ServeMux, client *whatsmeow.Client, s *MessageStore) {
	mux.HandleFunc("/api/disappearing", func(w http.ResponseWriter, r *http.Request) {
		req := struct {
			Recipient string  `json:"recipient"`
			Seconds   *uint32 `json:"seconds"`
		}{Recipient: r.URL.Query().Get("recipient")}
		if r.Method == http.MethodPost {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "invalid request", 400)
				return
			}
		} else if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", 405)
			return
		}
		chat, err := types.ParseJID(req.Recipient)
		if err != nil || chat.User == "" || (chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer && chat.Server != types.GroupServer) {
			http.Error(w, "invalid recipient", 400)
			return
		}
		key := resolveJID(client, chat).ToNonAD().String()
		if r.Method == http.MethodPost {
			if req.Seconds == nil || !validDisappearing(*req.Seconds) {
				http.Error(w, "invalid duration", 400)
				return
			}
			ts := time.Now()
			ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
			defer cancel()
			if err = client.SetDisappearingTimer(ctx, chat, time.Duration(*req.Seconds)*time.Second, ts); err == nil {
				err = s.setDisappearing(key, *req.Seconds, ts.Unix())
			}
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
		}
		seconds, ts, err := s.disappearing(key)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"success": true, "seconds": seconds, "setting_ts": ts})
	})
	mux.HandleFunc("/api/view_once/open", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", 405)
			return
		}
		var req struct {
			ChatJID   string `json:"chat_jid"`
			MessageID string `json:"message_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ChatJID == "" || req.MessageID == "" {
			http.Error(w, "invalid request", 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		data, mime, err := s.openViewOnce(ctx, req.ChatJID, req.MessageID, func(ctx context.Context) ([]byte, string, error) {
			kind, _, url, key, sha, enc, length, err := s.GetMediaInfo(req.MessageID, req.ChatJID)
			if err != nil {
				return nil, "", err
			}
			var mt whatsmeow.MediaType
			var mime string
			switch kind {
			case "image":
				mt = whatsmeow.MediaImage
				mime = "image/jpeg"
			case "video":
				mt = whatsmeow.MediaVideo
				mime = "video/mp4"
			case "audio":
				mt = whatsmeow.MediaAudio
				mime = "audio/ogg"
			default:
				return nil, "", errors.New("unsupported view-once media")
			}
			data, err := client.Download(ctx, &MediaDownloader{URL: url, DirectPath: extractDirectPathFromURL(url), MediaKey: key, FileSHA256: sha, FileEncSHA256: enc, FileLength: length, MediaType: mt})
			if kind == "image" && len(data) > 0 {
				mime = http.DetectContentType(data)
			}
			return data, mime, err
		})
		w.Header().Set("Cache-Control", "no-store, private")
		w.Header().Set("Pragma", "no-cache")
		if err != nil {
			status := 502
			if errors.Is(err, errViewOnceOpened) {
				status = 410
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.Header().Set("Content-Type", mime)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		chat, parseErr := types.ParseJID(req.ChatJID)
		fromMe, sender, ok := s.GetMessageMeta(req.MessageID, req.ChatJID)
		if parseErr != nil || !ok {
			http.Error(w, "opened but receipt metadata unavailable", 500)
			return
		}
		if !fromMe {
			if err := client.MarkRead(ctx, []types.MessageID{req.MessageID}, time.Now(), chat, targetSenderJID(chat, false, sender), types.ReceiptTypePlayed); err != nil {
				http.Error(w, fmt.Sprintf("opened but receipt failed: %v", err), 502)
				return
			}
		}
		w.Write(data)
	})
}
