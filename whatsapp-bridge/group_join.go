package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
)

// groupInvite: convite que chega como MENSAGEM (GroupInviteMessage). O código dela não abre
// pelo link: o WhatsApp exige também o grupo, quem convidou e a validade.
type groupInvite struct {
	Group, Inviter types.JID
	Code           string
	Expiration     int64
}

type groupJoiner interface {
	JoinGroupWithLink(ctx context.Context, code string) (types.JID, error)
	JoinGroupWithInvite(ctx context.Context, jid, inviter types.JID, code string, expiration int64) error
}

func migrateGroupInvites(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS group_invites (
 message_id TEXT PRIMARY KEY, group_jid TEXT NOT NULL, inviter TEXT NOT NULL,
 code TEXT NOT NULL, expiration INTEGER NOT NULL)`)
	return err
}

func (s *MessageStore) storeGroupInvite(id string, sender types.JID, fromMe bool, msg *waProto.Message) error {
	inv := msg.GetGroupInviteMessage()
	if inv == nil || fromMe || sender.IsEmpty() {
		return nil
	}
	_, err := s.db.Exec(`INSERT OR REPLACE INTO group_invites(message_id,group_jid,inviter,code,expiration) VALUES(?,?,?,?,?)`,
		id, inv.GetGroupJID(), sender.ToNonAD().String(), inv.GetInviteCode(), inv.GetInviteExpiration())
	return err
}

func (s *MessageStore) lastMessageInfo(chat types.JID) (*types.MessageInfo, error) {
	info := &types.MessageInfo{}
	err := s.db.QueryRow(`SELECT id,is_from_me,timestamp FROM messages WHERE chat_jid=? ORDER BY timestamp DESC LIMIT 1`, chat.String()).
		Scan(&info.ID, &info.IsFromMe, &info.Timestamp)
	return info, err
}

func (s *MessageStore) groupInvite(id string) (*groupInvite, error) {
	var group, inviter string
	inv := &groupInvite{}
	err := s.db.QueryRow(`SELECT group_jid,inviter,code,expiration FROM group_invites WHERE message_id=?`, id).
		Scan(&group, &inviter, &inv.Code, &inv.Expiration)
	if err != nil {
		return nil, err
	}
	if inv.Group, err = parseGroupJID(group); err != nil {
		return nil, err
	}
	inv.Inviter, err = types.ParseJID(inviter)
	return inv, err
}

// joinGroup entra pelo link (chat.whatsapp.com) ou pela mensagem de convite. refetch pede a
// mensagem de novo ao celular: convite recebido antes desta tabela não tem os dados guardados.
func joinGroup(ctx context.Context, c groupJoiner, s *MessageStore, link, messageID string, refetch func() error, wait time.Duration) (types.JID, error) {
	if messageID == "" {
		if !strings.HasPrefix(link, whatsmeow.InviteLinkPrefix) {
			return types.EmptyJID, fmt.Errorf("link de convite inválido")
		}
		code, _, _ := strings.Cut(strings.TrimPrefix(link, whatsmeow.InviteLinkPrefix), "?")
		return c.JoinGroupWithLink(ctx, code)
	}
	inv, err := s.groupInvite(messageID)
	if errors.Is(err, sql.ErrNoRows) {
		if err = refetch(); err != nil {
			return types.EmptyJID, err
		}
		for end := time.Now().Add(wait); ; time.Sleep(250 * time.Millisecond) {
			if inv, err = s.groupInvite(messageID); !errors.Is(err, sql.ErrNoRows) || time.Now().After(end) {
				break
			}
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return types.EmptyJID, fmt.Errorf("o celular não devolveu o convite %s", messageID)
	}
	if err != nil {
		return types.EmptyJID, err
	}
	return inv.Group, c.JoinGroupWithInvite(ctx, inv.Group, inv.Inviter, inv.Code, inv.Expiration)
}

// POST /api/group/join — {"link":"https://chat.whatsapp.com/..."} ou, para o convite que
// chegou como mensagem, {"chat":"...@s.whatsapp.net","message_id":"..."}.
func registerGroupJoinRoute(mux *http.ServeMux, client *whatsmeow.Client, s *MessageStore) {
	mux.HandleFunc("/api/group/join", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Link      string `json:"link"`
			Chat      string `json:"chat"`
			MessageID string `json:"message_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || (req.Link == "" && req.MessageID == "") {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		ctx := context.Background()
		refetch := func() error {
			chat, err := types.ParseJID(req.Chat)
			if err != nil || chat.User == "" {
				return fmt.Errorf("chat inválido: %q", req.Chat)
			}
			// o celular guarda a conversa pelo LID ou pelo telefone, e só responde pelo certo
			keys := []types.JID{chat}
			if lid, err := client.Store.LIDs.GetLIDForPN(ctx, chat); err == nil && !lid.IsEmpty() {
				keys = append(keys, lid)
			}
			last, lastErr := s.lastMessageInfo(chat)
			for _, key := range keys {
				if _, err := client.SendPeerMessage(ctx, client.BuildUnavailableMessageRequest(key, key, req.MessageID)); err != nil {
					return err
				}
				// o histórico só traz o que veio ANTES da âncora: sem mensagem depois do convite, não serve
				if lastErr == nil && last.ID != req.MessageID {
					last.Chat = key
					if _, err := client.SendPeerMessage(ctx, client.BuildHistorySyncRequest(last, 50)); err != nil {
						return err
					}
				}
			}
			return nil
		}
		w.Header().Set("Content-Type", "application/json")
		group, err := joinGroup(ctx, client, s, req.Link, req.MessageID, refetch, 25*time.Second)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: err.Error()})
			return
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"success": true, "jid": group.String()})
	})
}
