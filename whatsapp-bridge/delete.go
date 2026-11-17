package main

// Apagar "para mim" (qualquer mensagem, inclusive recebida) e apagar a conversa inteira
// (Alan, 17/11/2026). Os dois são app state (regular_high), não mensagem: a remoção sobe
// pro WhatsApp e some em TODOS os aparelhos do número, como no celular. O contrário também
// vale: apagou no celular, chega events.DeleteForMe/DeleteChat e a linha sai do store aqui.
// Diferente do "apagar para todos" (revoked_at, a linha fica marcada), aqui a linha SAI.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// DeleteMessage tira a mensagem (e as reações a ela) do store local.
func (store *MessageStore) DeleteMessage(id, chatJID string) (int64, error) {
	res, err := store.db.Exec(`DELETE FROM messages WHERE id = ? AND chat_jid = ?`, id, chatJID)
	if err != nil {
		return 0, err
	}
	store.db.Exec(`DELETE FROM reactions WHERE chat_jid = ? AND message_id = ?`, chatJID, id)
	n, _ := res.RowsAffected()
	return n, nil
}

// DeleteChat tira a conversa inteira (mensagens, reações e a linha da lista) do store local.
func (store *MessageStore) DeleteChat(chatJID string) (int64, error) {
	res, err := store.db.Exec(`DELETE FROM messages WHERE chat_jid = ?`, chatJID)
	if err != nil {
		return 0, err
	}
	store.db.Exec(`DELETE FROM reactions WHERE chat_jid = ?`, chatJID)
	store.db.Exec(`DELETE FROM chats WHERE jid = ?`, chatJID)
	n, _ := res.RowsAffected()
	return n, nil
}

// messageTimestamp: hora da mensagem no store (o patch do WhatsApp exige).
func (store *MessageStore) messageTimestamp(id, chatJID string) (time.Time, bool) {
	var ts time.Time
	err := store.db.QueryRow(`SELECT timestamp FROM messages WHERE id = ? AND chat_jid = ?`, id, chatJID).Scan(&ts)
	return ts, err == nil
}

// lastMessage: a mais nova da conversa, para o range do deleteChat.
func (store *MessageStore) lastMessage(chatJID string) (id string, fromMe bool, sender string, ts time.Time, ok bool) {
	err := store.db.QueryRow(
		`SELECT id, is_from_me, IFNULL(sender, ''), timestamp FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT 1`,
		chatJID).Scan(&id, &fromMe, &sender, &ts)
	return id, fromMe, sender, ts, err == nil
}

// buildDeleteForMe: o whatsmeow só decodifica este patch (não tem Build*); índice e
// versão seguem o que o próprio appstate.go lê: [deleteMessageForMe, chat, id, fromMe, participante|"0"].
func buildDeleteForMe(chat, sender types.JID, id string, fromMe bool, msgTS time.Time) appstate.PatchInfo {
	isFromMe, participant := "0", "0"
	if fromMe {
		isFromMe = "1"
	}
	if chat.Server == types.GroupServer && !fromMe && !sender.IsEmpty() {
		participant = sender.String()
	}
	return appstate.PatchInfo{
		Type: appstate.WAPatchRegularHigh,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexDeleteMessageForMe, chat.String(), id, isFromMe, participant},
			Version: 3,
			Value: &waSyncAction.SyncActionValue{
				DeleteMessageForMeAction: &waSyncAction.DeleteMessageForMeAction{
					DeleteMedia:      proto.Bool(true),
					MessageTimestamp: proto.Int64(msgTS.Unix()),
				},
			},
		}},
	}
}

func deleteForMe(client *whatsmeow.Client, store *MessageStore, recipient, messageID string) (bool, string) {
	if messageID == "" {
		return false, "message_id is required"
	}
	chat, err := parseRecipientJID(recipient)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err)
	}
	fromMe, sender, ok := store.GetMessageMeta(messageID, chat.String())
	if !ok {
		return false, "mensagem alvo não está no histórico local"
	}
	ts, _ := store.messageTimestamp(messageID, chat.String())
	if client.IsConnected() {
		patch := buildDeleteForMe(chat, targetSenderJID(chat, fromMe, sender), messageID, fromMe, ts)
		if err := sendAppStateHealing(client, patch); err != nil {
			return false, fmt.Sprintf("Error deleting for me: %v", err)
		}
	} else {
		return false, "Not connected to WhatsApp"
	}
	if _, err := store.DeleteMessage(messageID, chat.String()); err != nil {
		return false, fmt.Sprintf("apagou no WhatsApp mas não no store local: %v", err)
	}
	return true, "ok"
}

func deleteChat(client *whatsmeow.Client, store *MessageStore, recipient string) (bool, string) {
	chat, err := parseRecipientJID(recipient)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err)
	}
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}
	var key *waCommon.MessageKey
	lastTS := time.Now()
	if id, fromMe, sender, ts, ok := store.lastMessage(chat.String()); ok {
		lastTS = ts
		key = &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(fromMe), ID: proto.String(id)}
		if p := targetSenderJID(chat, fromMe, sender); chat.Server == types.GroupServer && !p.IsEmpty() {
			key.Participant = proto.String(p.String())
		}
	}
	if err := sendAppStateHealing(client, appstate.BuildDeleteChat(chat, lastTS, key, true)); err != nil {
		return false, fmt.Sprintf("Error deleting chat: %v", err)
	}
	n, err := store.DeleteChat(chat.String())
	if err != nil {
		return false, fmt.Sprintf("apagou no WhatsApp mas não no store local: %v", err)
	}
	return true, fmt.Sprintf("conversa apagada (%d mensagens)", n)
}

// applyDeleteEvent: o apagar feito no celular (ou outro aparelho) chega como app state.
// ok=false quando o evento não é de apagar.
func applyDeleteEvent(store *MessageStore, evt interface{}) bool {
	switch v := evt.(type) {
	case *events.DeleteForMe:
		store.DeleteMessage(v.MessageID, v.ChatJID.String())
		return true
	case *events.DeleteChat:
		store.DeleteChat(v.JID.String())
		return true
	}
	return false
}

// registerDeleteRoutes: POST /api/delete {recipient, message_id} e POST /api/chat/delete {chat}.
func registerDeleteRoutes(mux *http.ServeMux, client *whatsmeow.Client, store *MessageStore) {
	reply := func(w http.ResponseWriter, ok bool, msg string) {
		w.Header().Set("Content-Type", "application/json")
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(SendMessageResponse{Success: ok, Message: msg})
	}
	mux.HandleFunc("/api/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Recipient string `json:"recipient"`
			MessageID string `json:"message_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Recipient == "" || req.MessageID == "" {
			http.Error(w, "recipient and message_id are required", http.StatusBadRequest)
			return
		}
		ok, msg := deleteForMe(client, store, req.Recipient, req.MessageID)
		reply(w, ok, msg)
	})
	mux.HandleFunc("/api/chat/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Chat string `json:"chat"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Chat == "" {
			http.Error(w, "chat is required", http.StatusBadRequest)
			return
		}
		ok, msg := deleteChat(client, store, req.Chat)
		reply(w, ok, msg)
	})
}
