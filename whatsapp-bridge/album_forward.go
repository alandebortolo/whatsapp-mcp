package main

// Encaminhar de verdade e álbum (20/11/2026, paridade com o WhatsApp nativo).
// Encaminhar = mensagem nova com ContextInfo.IsForwarded e ForwardingScore = original+1,
// mídia incluída (baixada do store e subida de novo: URL velha de upload vence, e a
// reupload pelo whatsmeow é o caminho que já funciona no /api/send).
// Álbum = uma casca AlbumMessage (só a contagem) e cada foto/vídeo com
// MessageContextInfo.MessageAssociation apontando para ela; o store grava album_id.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

type sendExtra struct {
	ViewOnce    bool
	Forwarded   int    // >0: sai marcada "Encaminhada" com este score
	AlbumParent string // id da casca do álbum: a mídia sai como foto do álbum
	FileName    string // documento encaminhado leva o nome original
}

// albumID acha a casca do álbum em qualquer nível do envelope (fora, dentro do
// AssociatedChild, dentro da efêmera). "" = não é foto de álbum.
func albumID(msg *waProto.Message) string {
	for i := 0; i < 6 && msg != nil; i++ {
		a := msg.GetMessageContextInfo().GetMessageAssociation()
		if a.GetAssociationType() == waE2E.MessageAssociation_MEDIA_ALBUM && a.GetParentMessageKey().GetID() != "" {
			return a.GetParentMessageKey().GetID()
		}
		next := unwrapOnce(msg)
		if next == msg {
			return ""
		}
		msg = next
	}
	return ""
}

// SetAlbum fora do UPSERT (molde do SetForwarded): reentrega sem associação não apaga.
func (store *MessageStore) SetAlbum(id, chatJID, album string) error {
	if album == "" {
		return nil
	}
	_, err := store.db.Exec(`UPDATE messages SET album_id = ? WHERE id = ? AND chat_jid = ?`, album, id, chatJID)
	return err
}

// markForwarded pendura IsForwarded+score no ContextInfo do tipo da mensagem. Texto puro
// (Conversation) não tem ContextInfo: vira ExtendedText.
func markForwarded(msg *waProto.Message, score int) {
	if msg.Conversation != nil {
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{Text: msg.Conversation}
		msg.Conversation = nil
	}
	set := func(cur **waProto.ContextInfo) {
		if *cur == nil {
			*cur = &waProto.ContextInfo{}
		}
		(*cur).IsForwarded = proto.Bool(true)
		(*cur).ForwardingScore = proto.Uint32(uint32(score))
	}
	switch {
	case msg.ExtendedTextMessage != nil:
		set(&msg.ExtendedTextMessage.ContextInfo)
	case msg.ImageMessage != nil:
		set(&msg.ImageMessage.ContextInfo)
	case msg.VideoMessage != nil:
		set(&msg.VideoMessage.ContextInfo)
	case msg.AudioMessage != nil:
		set(&msg.AudioMessage.ContextInfo)
	case msg.DocumentMessage != nil:
		set(&msg.DocumentMessage.ContextInfo)
	case msg.StickerMessage != nil:
		set(&msg.StickerMessage.ContextInfo)
	}
}

func setAlbumParent(msg *waProto.Message, chatJID, parentID string) {
	if msg.MessageContextInfo == nil {
		msg.MessageContextInfo = &waProto.MessageContextInfo{}
	}
	msg.MessageContextInfo.MessageAssociation = &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
		ParentMessageKey: &waProto.MessageKey{
			RemoteJID: proto.String(chatJID), FromMe: proto.Bool(true), ID: proto.String(parentID)},
	}
}

func albumKind(path string) string {
	switch strings.ToLower(strings.TrimPrefix(filepath.Ext(path), ".")) {
	case "jpg", "jpeg", "png", "webp", "gif":
		return "image"
	case "mp4", "mov", "avi":
		return "video"
	}
	return ""
}

// albumMediaOK: álbum é 2+ fotos/vídeos (o WhatsApp não agrupa documento nem áudio).
func albumMediaOK(paths []string) bool {
	if len(paths) < 2 {
		return false
	}
	for _, p := range paths {
		if albumKind(p) == "" {
			return false
		}
	}
	return true
}

func albumShell(paths []string) *waE2E.AlbumMessage {
	var img, vid uint32
	for _, p := range paths {
		if albumKind(p) == "video" {
			vid++
		} else {
			img++
		}
	}
	return &waE2E.AlbumMessage{ExpectedImageCount: proto.Uint32(img), ExpectedVideoCount: proto.Uint32(vid)}
}

// sendAlbum manda a casca e depois cada mídia apontando para ela; a legenda vai na 1ª.
// Lista que não forma álbum (1 arquivo, documento no meio) sai avulsa, uma por uma.
func sendAlbum(client *whatsmeow.Client, store *MessageStore, recipient, caption string, paths []string, manual bool) (bool, string) {
	if !manual && !whatsappSendAllowedAt(time.Now()) {
		return false, whatsappQuietHoursMessage()
	}
	parent := ""
	if albumMediaOK(paths) {
		if !client.IsConnected() {
			return false, "Not connected to WhatsApp"
		}
		jid, err := parseRecipientJID(recipient)
		if err != nil {
			return false, fmt.Sprintf("Error parsing JID: %v", err)
		}
		parent = client.GenerateMessageID()
		if _, err := client.SendMessage(context.Background(), jid, &waProto.Message{AlbumMessage: albumShell(paths)},
			whatsmeow.SendRequestExtra{ID: parent}); err != nil {
			return false, fmt.Sprintf("Error sending album: %v", err)
		}
	}
	for i, p := range paths {
		text := ""
		if i == 0 {
			text = caption
		}
		if ok, out, _ := sendMessageWith(client, store, recipient, text, p, "", nil, false, manual, sendExtra{AlbumParent: parent}); !ok {
			return false, fmt.Sprintf("%d/%d: %s", i+1, len(paths), out)
		}
	}
	return true, fmt.Sprintf("%d mídias enviadas para %s", len(paths), recipient)
}

// forwardStored reenvia a mensagem do store para cada destino, marcada como encaminhada.
func forwardStored(client *whatsmeow.Client, store *MessageStore, chatJID, id string, recipients []string, manual bool) []map[string]any {
	var content, mediaType, filename string
	var score int
	err := store.db.QueryRow(`SELECT IFNULL(content,''), IFNULL(media_type,''), IFNULL(filename,''), IFNULL(forwarded,0)
		FROM messages WHERE id = ? AND chat_jid = ?`, id, chatJID).Scan(&content, &mediaType, &filename, &score)
	fail := func(m string) []map[string]any {
		out := make([]map[string]any, 0, len(recipients))
		for _, r := range recipients {
			out = append(out, map[string]any{"recipient": r, "success": false, "message": m})
		}
		return out
	}
	if err != nil {
		return fail("mensagem não está no histórico local desta conversa")
	}
	if err := store.checkNotExpired(chatJID, id); err != nil {
		return fail(err.Error())
	}
	path := ""
	if mediaType != "" {
		ok, _, _, p, derr := downloadMedia(client, store, id, chatJID)
		if !ok || derr != nil {
			return fail(fmt.Sprintf("mídia da original não baixou: %v", derr))
		}
		path = p
	}
	extra := sendExtra{Forwarded: score + 1}
	if mediaType == "document" {
		extra.FileName = filename
	}
	out := make([]map[string]any, 0, len(recipients))
	for _, r := range recipients {
		ok, msg, newID := sendMessageWith(client, store, r, content, path, "", nil, mediaType == "sticker", manual, extra)
		out = append(out, map[string]any{"recipient": r, "success": ok, "message": msg, "id": newID})
	}
	return out
}

func registerForwardRoute(mux *http.ServeMux, client *whatsmeow.Client, store *MessageStore) {
	// POST {"chat_jid","message_id","recipients":[...],"manual"} → um resultado por destino.
	mux.HandleFunc("/api/forward", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ChatJID    string   `json:"chat_jid"`
			MessageID  string   `json:"message_id"`
			Recipients []string `json:"recipients"`
			Manual     bool     `json:"manual"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ChatJID == "" || req.MessageID == "" ||
			len(req.Recipients) == 0 || len(req.Recipients) > 20 {
			http.Error(w, "chat_jid, message_id e 1 a 20 recipients", http.StatusBadRequest)
			return
		}
		if j, err := types.ParseJID(req.ChatJID); err == nil {
			req.ChatJID = resolveJID(client, j).ToNonAD().String()
		}
		results := forwardStored(client, store, req.ChatJID, req.MessageID, req.Recipients, req.Manual)
		all := true
		for _, res := range results {
			all = all && res["success"] == true
		}
		w.Header().Set("Content-Type", "application/json")
		if !all {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(map[string]any{"success": all, "results": results,
			"message": fmt.Sprintf("%d destino(s)", len(results))})
	})
}
