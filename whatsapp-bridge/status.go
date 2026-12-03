package main

// Status (stories). Os status RECEBIDOS já entram pelo handleMessage com chat_jid
// "status@broadcast" (o Clauditor lê dali); marcar como visto é o /api/read com
// recipient=status@broadcast e sender=autor. Aqui mora só o que faltava: POSTAR um
// status escolhendo quem vê, sem mexer na privacidade do número.
//
// Quem vê, como no app do WhatsApp:
//   - "contacts": o padrão do celular (whatsmeow lê a privacidade de status da conta);
//   - "only":     só a lista dada;
//   - "except":   meus contatos menos a lista.
// O whatsmeow só sabe o primeiro (SendMessage para status@broadcast). Para os outros
// dois, o mesmo caminho do SendMessage com a lista explícita, pelas DangerousInternals.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"
	"unsafe"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

type statusPostRequest struct {
	Text      string   `json:"text"`
	MediaPath string   `json:"media_path"` // jpg/png/webp/mp4/mov; Text vira legenda
	BgArgb    uint32   `json:"bg_argb"`    // fundo do status de texto (0 = verde do WhatsApp)
	Font      int32    `json:"font"`
	Audience  string   `json:"audience"` // contacts | only | except
	JIDs      []string `json:"jids"`
}

const statusDefaultBg = 0xFF1E8C5A

// statusRecipients resolve a lista explícita. nil = deixar o whatsmeow usar a privacidade
// da conta ("contacts"). Erro em vez de lista vazia: status para ninguém não existe.
func statusRecipients(audience string, raw []string, contacts map[types.JID]types.ContactInfo) ([]types.JID, error) {
	list := make([]types.JID, 0, len(raw))
	seen := map[types.JID]bool{}
	for _, r := range raw {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		j, err := parseRecipientJID(r)
		if err != nil || j.Server != types.DefaultUserServer {
			return nil, fmt.Errorf("contato inválido para status: %q", r)
		}
		j = j.ToNonAD()
		if !seen[j] {
			seen[j] = true
			list = append(list, j)
		}
	}
	switch audience {
	case "", "contacts":
		return nil, nil
	case "only":
		if len(list) == 0 {
			return nil, errors.New("\"only\" precisa de pelo menos um contato")
		}
		return list, nil
	case "except":
		out := []types.JID{}
		for j, c := range contacts { // mesmo critério do whatsmeow: contato com nome na agenda
			if c.FullName != "" && j.Server == types.DefaultUserServer && !seen[j.ToNonAD()] {
				out = append(out, j.ToNonAD())
			}
		}
		if len(out) == 0 {
			return nil, errors.New("ninguém sobra na lista \"except\"")
		}
		return out, nil
	}
	return nil, fmt.Errorf("audience desconhecido: %q (contacts|only|except)", audience)
}

// buildStatusMessage monta o protobuf do status: texto com fundo, ou foto/vídeo com legenda.
func buildStatusMessage(ctx context.Context, client *whatsmeow.Client, req statusPostRequest) (*waProto.Message, error) {
	if req.MediaPath == "" {
		if strings.TrimSpace(req.Text) == "" {
			return nil, errors.New("status sem texto e sem mídia")
		}
		bg := req.BgArgb
		if bg == 0 {
			bg = statusDefaultBg
		}
		return &waProto.Message{ExtendedTextMessage: &waProto.ExtendedTextMessage{
			Text:           proto.String(req.Text),
			BackgroundArgb: proto.Uint32(bg),
			TextArgb:       proto.Uint32(0xFFFFFFFF),
			Font:           waProto.ExtendedTextMessage_FontType(req.Font).Enum(),
		}}, nil
	}
	ext := strings.ToLower(req.MediaPath[strings.LastIndex(req.MediaPath, ".")+1:])
	mimes := map[string]string{"jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png",
		"webp": "image/webp", "mp4": "video/mp4", "mov": "video/quicktime"}
	mimeType, ok := mimes[ext]
	if !ok {
		return nil, fmt.Errorf("status aceita foto ou vídeo, não .%s", ext)
	}
	data, err := os.ReadFile(req.MediaPath)
	if err != nil {
		return nil, fmt.Errorf("lendo a mídia: %v", err)
	}
	kind := whatsmeow.MediaImage
	if strings.HasPrefix(mimeType, "video/") {
		kind = whatsmeow.MediaVideo
	}
	up, err := client.Upload(ctx, data, kind)
	if err != nil {
		return nil, fmt.Errorf("upload da mídia: %v", err)
	}
	if kind == whatsmeow.MediaVideo {
		return &waProto.Message{VideoMessage: &waProto.VideoMessage{
			Caption: proto.String(req.Text), Mimetype: proto.String(mimeType),
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
		}}, nil
	}
	return &waProto.Message{ImageMessage: &waProto.ImageMessage{
		Caption: proto.String(req.Text), Mimetype: proto.String(mimeType),
		URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
		FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
	}}, nil
}

// clientSendLock devolve o messageSendLock do whatsmeow: o envio com lista explícita tem de
// esperar a mesma fila do SendMessage ("everything will explode if you send a message to
// the same user twice in parallel"). Campo sumiu numa atualização = erro, nunca envio solto.
func clientSendLock(client *whatsmeow.Client) (*sync.Mutex, error) {
	f := reflect.ValueOf(client).Elem().FieldByName("messageSendLock")
	if !f.IsValid() || f.Type() != reflect.TypeOf(sync.Mutex{}) {
		return nil, errors.New("whatsmeow sem messageSendLock: status com lista precisa de revisão (status.go)")
	}
	return (*sync.Mutex)(unsafe.Pointer(f.UnsafeAddr())), nil
}

// sendGroupMethod acha DangerousInternals().SendGroup; o último parâmetro (nodeExtraParams)
// não é exportado, então a chamada é por reflect com o valor zero dele.
func sendGroupMethod(client *whatsmeow.Client) (reflect.Value, error) {
	m := reflect.ValueOf(client.DangerousInternals()).MethodByName("SendGroup")
	if !m.IsValid() || m.Type().NumIn() != 8 || m.Type().NumOut() != 3 {
		return reflect.Value{}, errors.New("whatsmeow mudou SendGroup: status com lista precisa de revisão (status.go)")
	}
	return m, nil
}

// sendStatusTo é o SendMessage para status@broadcast com a lista de quem vê dada por nós.
func sendStatusTo(ctx context.Context, client *whatsmeow.Client, msg *waProto.Message, participants []types.JID) (types.MessageID, time.Time, error) {
	lock, err := clientSendLock(client)
	if err != nil {
		return "", time.Time{}, err
	}
	sendGroup, err := sendGroupMethod(client)
	if err != nil {
		return "", time.Time{}, err
	}
	in := client.DangerousInternals()
	own := in.GetOwnID()
	if own.IsEmpty() {
		return "", time.Time{}, whatsmeow.ErrNotLoggedIn
	}
	hasSelf := false
	for _, p := range participants {
		hasSelf = hasSelf || p.User == own.User
	}
	if !hasSelf { // os outros aparelhos do dono também recebem, como no getBroadcastListParticipants
		participants = append(participants, own.ToNonAD())
	}
	to := types.StatusBroadcastJID
	id := client.GenerateMessageID()

	lock.Lock()
	defer lock.Unlock()
	if err := in.AddRecentMessage(ctx, to, id, msg, nil); err != nil { // reenvio a quem não decifrou
		return "", time.Time{}, err
	}
	respChan := in.WaitResponse(id)
	out := sendGroup.Call([]reflect.Value{
		reflect.ValueOf(ctx), reflect.ValueOf(own), reflect.ValueOf(to), reflect.ValueOf(participants),
		reflect.ValueOf(id), reflect.ValueOf(msg), reflect.ValueOf(&whatsmeow.MessageDebugTimings{}),
		reflect.New(sendGroup.Type().In(7)).Elem(),
	})
	if e, _ := out[2].Interface().(error); e != nil {
		in.CancelResponse(id, respChan)
		return "", time.Time{}, e
	}
	select {
	case node := <-respChan:
		if node.Tag == "stream:error" {
			return id, time.Time{}, errors.New("conexão caiu durante o envio do status")
		}
		ag := node.AttrGetter()
		if code := ag.OptionalInt("error"); code != 0 {
			return id, time.Time{}, fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, code)
		}
		ts := ag.OptionalUnixTime("t")
		if ts.IsZero() {
			ts = time.Now()
		}
		return id, ts, nil
	case <-time.After(75 * time.Second):
		in.CancelResponse(id, respChan)
		return id, time.Time{}, whatsmeow.ErrMessageTimedOut
	case <-ctx.Done():
		in.CancelResponse(id, respChan)
		return id, time.Time{}, ctx.Err()
	}
}

func postStatus(client *whatsmeow.Client, store *MessageStore, req statusPostRequest) (map[string]any, error) {
	if !client.IsConnected() {
		return nil, errors.New("Not connected to WhatsApp")
	}
	ctx := context.Background()
	var contacts map[types.JID]types.ContactInfo
	if req.Audience == "except" {
		var err error
		if contacts, err = client.Store.Contacts.GetAllContacts(ctx); err != nil {
			return nil, fmt.Errorf("lendo contatos: %v", err)
		}
	}
	recipients, err := statusRecipients(req.Audience, req.JIDs, contacts)
	if err != nil {
		return nil, err
	}
	msg, err := buildStatusMessage(ctx, client, req)
	if err != nil {
		return nil, err
	}
	var id types.MessageID
	var ts time.Time
	if recipients == nil {
		resp, e := client.SendMessage(ctx, types.StatusBroadcastJID, msg)
		id, ts, err = resp.ID, resp.Timestamp, e
	} else {
		id, ts, err = sendStatusTo(ctx, client, msg, recipients)
	}
	if err != nil {
		return nil, fmt.Errorf("enviando status: %v", err)
	}
	// o whatsmeow não devolve o nosso como evento: grava igual ao handleMessage, para o
	// "Meu status" do Clauditor mostrar o que saiu.
	chat := types.StatusBroadcastJID.String()
	if err := store.TouchChat(chat, "status", ts); err != nil {
		fmt.Printf("Warning: status sent but chat not touched: %v\n", err)
	}
	mt, fn, url, mk, sha, enc, ln := extractMediaInfo(msg)
	if err := store.StoreMessage(id, chat, client.Store.ID.User, extractTextContent(msg), ts, true,
		mt, fn, url, mk, sha, enc, ln, "", "", ""); err != nil {
		fmt.Printf("Warning: status sent but not stored locally: %v\n", err)
	}
	audience := req.Audience
	if audience == "" {
		audience = "contacts"
	}
	return map[string]any{"success": true, "message": "status publicado", "id": id,
		"audience": audience, "recipients": len(recipients)}, nil
}

func registerStatusRoutes(mux *http.ServeMux, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/status/post", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req statusPostRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		out, err := postStatus(client, store, req)
		if err != nil {
			fmt.Printf("status post falhou: %v\n", err)
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: err.Error()})
			return
		}
		json.NewEncoder(w).Encode(out)
	})
}

// quoteForReply é o GetMessageQuote da resposta-citação, com a volta do status: responder
// um status é mensagem na conversa do autor citando o id que mora em status@broadcast
// (RemoteJID diz ao celular dele que a citada é um status). Status só de mídia não tem
// texto: "Status" no lugar, para a citação não sair vazia.
func (store *MessageStore) quoteForReply(id, chatJID string) (fromMe bool, sender, text, remote string, ok bool) {
	if fromMe, sender, text, ok = store.GetMessageQuote(id, chatJID); ok {
		return
	}
	remote = types.StatusBroadcastJID.String()
	if fromMe, sender, text, ok = store.GetMessageQuote(id, remote); !ok {
		return false, "", "", "", false
	}
	if strings.TrimSpace(text) == "" {
		text = "Status"
	}
	return
}
