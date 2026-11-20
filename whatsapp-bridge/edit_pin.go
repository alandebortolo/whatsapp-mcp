package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// editWindow é o prazo que o WhatsApp dá para editar uma mensagem própria.
const editWindow = 15 * time.Minute

// defaultPinSecs: duração padrão do "fixar" no WhatsApp (7 dias).
const defaultPinSecs = 604800

// SetEdited troca o texto da mensagem e grava edited_at. Só a edição mais nova vale:
// edição velha que chega depois (reentrega, ordem trocada) não desfaz a atual.
func (store *MessageStore) SetEdited(id, chatJID, content string, ts time.Time) (int64, error) {
	if id == "" || chatJID == "" {
		return 0, nil
	}
	res, err := store.db.Exec(
		`UPDATE messages SET content = ?, edited_at = ? WHERE id = ? AND chat_jid = ? AND (edited_at IS NULL OR edited_at <= ?)`,
		content, ts, id, chatJID, ts)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// SetPinned fixa (pinned_at + pin_expires) ou desafixa (limpa os dois) a mensagem.
func (store *MessageStore) SetPinned(id, chatJID string, ts time.Time, secs uint32, unpin bool) error {
	if id == "" || chatJID == "" {
		return nil
	}
	var err error
	if unpin {
		_, err = store.db.Exec(`UPDATE messages SET pinned_at = NULL, pin_expires = NULL WHERE id = ? AND chat_jid = ?`, id, chatJID)
	} else {
		if secs == 0 {
			secs = defaultPinSecs
		}
		_, err = store.db.Exec(`UPDATE messages SET pinned_at = ?, pin_expires = ? WHERE id = ? AND chat_jid = ?`,
			ts, ts.Add(time.Duration(secs)*time.Second), id, chatJID)
	}
	return err
}

// applyEdit trata a edição recebida (do outro lado ou do celular do dono). O whatsmeow já
// desembrulha o EditedMessage: aqui chega ProtocolMessage MESSAGE_EDIT com a chave da alvo
// e o conteúdo novo. Como o revoke, não é mensagem nova: não bumpa a conversa.
func applyEdit(store *MessageStore, chatJID string, msg *events.Message, logger waLog.Logger) bool {
	if msg == nil || msg.Message == nil {
		return false
	}
	p := msg.Message.GetProtocolMessage()
	if p == nil || p.GetType() != waProto.ProtocolMessage_MESSAGE_EDIT {
		return false
	}
	id := p.GetKey().GetID()
	text := extractTextContent(p.GetEditedMessage())
	if id == "" || text == "" {
		return true
	}
	n, err := store.SetEdited(id, chatJID, text, msg.Info.Timestamp)
	if err != nil {
		logger.Warnf("edição de %s em %s não gravada: %v", id, chatJID, err)
	} else if n == 0 {
		logger.Infof("edição de %s em %s: alvo ausente ou edição mais nova já gravada", id, chatJID)
	}
	return true
}

// applyPin trata o fixar/desafixar mensagem recebido (antes caía em silentDrop).
func applyPin(store *MessageStore, chatJID string, msg *events.Message, logger waLog.Logger) bool {
	if msg == nil || msg.Message == nil {
		return false
	}
	p := msg.Message.GetPinInChatMessage()
	if p == nil {
		return false
	}
	id := p.GetKey().GetID()
	unpin := p.GetType() == waProto.PinInChatMessage_UNPIN_FOR_ALL
	if !unpin && p.GetType() != waProto.PinInChatMessage_PIN_FOR_ALL {
		return true
	}
	secs := msg.Message.GetMessageContextInfo().GetMessageAddOnDurationInSecs()
	if err := store.SetPinned(id, chatJID, msg.Info.Timestamp, secs, unpin); err != nil {
		logger.Warnf("fixar %s em %s não gravado: %v", id, chatJID, err)
	}
	return true
}

// sendWhatsAppEdit edita uma mensagem NOSSA de texto dentro dos 15 min do WhatsApp. A
// edição que nós mandamos não volta como events.Message: a troca local é gravada aqui.
func sendWhatsAppEdit(client *whatsmeow.Client, messageStore *MessageStore, recipient, messageID, text string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}
	if strings.TrimSpace(messageID) == "" || strings.TrimSpace(text) == "" {
		return false, "message_id e text são obrigatórios"
	}
	chat, err := parseRecipientJID(recipient)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err)
	}
	var fromMe bool
	var ts time.Time
	var media string
	if err := messageStore.db.QueryRow(
		`SELECT is_from_me, timestamp, IFNULL(media_type, '') FROM messages WHERE id = ? AND chat_jid = ?`,
		messageID, chat.String()).Scan(&fromMe, &ts, &media); err != nil {
		return false, "mensagem alvo não está no histórico local"
	}
	if !fromMe {
		return false, "só edita mensagem nossa"
	}
	if media != "" {
		return false, "só edita mensagem de texto"
	}
	if time.Since(ts) > editWindow {
		return false, "passou dos 15 minutos que o WhatsApp deixa editar"
	}
	resp, err := client.SendMessage(context.Background(), chat,
		client.BuildEdit(chat, types.MessageID(messageID), &waProto.Message{Conversation: proto.String(text)}))
	if err != nil {
		return false, fmt.Sprintf("Error sending edit: %v", err)
	}
	if _, err := messageStore.SetEdited(messageID, chat.String(), text, resp.Timestamp); err != nil {
		fmt.Printf("Warning: edit sent but not stored locally: %v\n", err)
	}
	return true, "ok"
}

func registerEditRoutes(mux *http.ServeMux, client *whatsmeow.Client, messageStore *MessageStore) {
	mux.HandleFunc("/api/edit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Recipient string `json:"recipient"`
			MessageID string `json:"message_id"`
			Text      string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.Recipient == "" || req.MessageID == "" || strings.TrimSpace(req.Text) == "" {
			http.Error(w, "recipient, message_id e text são obrigatórios", http.StatusBadRequest)
			return
		}
		success, message := sendWhatsAppEdit(client, messageStore, req.Recipient, req.MessageID, req.Text)
		w.Header().Set("Content-Type", "application/json")
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(SendMessageResponse{Success: success, Message: message})
	})
}
