package main

// Mensagens "ricas" que o texto achatado não carrega: prévia de link (título,
// descrição, miniatura), enquete (opções + votos decifrados) e o envio de enquete,
// voto, localização e contato. Mora num arquivo próprio para não disputar main.go
// com outros terminais: main.go só chama os ganchos daqui.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// migrateRich: colunas e tabela das mensagens ricas. ALTER repetido devolve
// "duplicate column name" — esperado, como no laço do NewMessageStore.
func migrateRich(db *sql.DB) error {
	for _, col := range []string{"link_title TEXT", "link_desc TEXT", "link_url TEXT", "link_thumb TEXT", "poll TEXT"} {
		db.Exec("ALTER TABLE messages ADD COLUMN " + col)
	}
	// Voto não é mensagem: um por votante por enquete (o último vale; vazio = tirou).
	// options = hashes SHA-256 (hex) das opções escolhidas — é o que o protocolo manda;
	// quem lê casa com sha256(nome da opção). Sem FK: a enquete pode chegar depois.
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS poll_votes (
		chat_jid TEXT NOT NULL,
		poll_id TEXT NOT NULL,
		voter TEXT NOT NULL,
		options TEXT NOT NULL,
		timestamp TIMESTAMP,
		PRIMARY KEY (chat_jid, poll_id, voter))`)
	return err
}

type pollInfo struct {
	Name       string   `json:"name"`
	Options    []string `json:"options"`
	Selectable int      `json:"selectable"`
}

func pollOf(msg *waProto.Message) *pollInfo {
	msg = unwrapMessage(msg)
	p := msg.GetPollCreationMessage()
	if p == nil {
		p = msg.GetPollCreationMessageV2()
	}
	if p == nil {
		p = msg.GetPollCreationMessageV3()
	}
	if p == nil {
		return nil
	}
	out := &pollInfo{Name: p.GetName(), Selectable: int(p.GetSelectableOptionsCount())}
	for _, o := range p.GetOptions() {
		out.Options = append(out.Options, o.GetOptionName())
	}
	return out
}

// SetRich grava prévia de link e enquete da mensagem. Fora do UPSERT como o
// forwarded: só escreve o que existe, então reentrega pobre não apaga o rico.
func (store *MessageStore) SetRich(id, chatJID string, msg *waProto.Message) error {
	if msg == nil {
		return nil
	}
	if p := pollOf(msg); p != nil {
		b, _ := json.Marshal(p)
		if _, err := store.db.Exec(`UPDATE messages SET poll = ? WHERE id = ? AND chat_jid = ?`, string(b), id, chatJID); err != nil {
			return err
		}
	}
	et := unwrapMessage(msg).GetExtendedTextMessage()
	if et == nil || (et.GetTitle() == "" && et.GetMatchedText() == "") {
		return nil
	}
	thumb := ""
	if jpg := et.GetJPEGThumbnail(); len(jpg) > 0 {
		dir := filepath.Join(store.storeDir, strings.ReplaceAll(chatJID, ":", "_"))
		if err := os.MkdirAll(dir, 0755); err == nil {
			p := filepath.Join(dir, "linkthumb_"+safeName(id)+".jpg")
			if os.WriteFile(p, jpg, 0644) == nil {
				thumb, _ = filepath.Abs(p)
			}
		}
	}
	_, err := store.db.Exec(`UPDATE messages SET link_title = ?, link_desc = ?, link_url = ?,
		link_thumb = COALESCE(NULLIF(?, ''), link_thumb) WHERE id = ? AND chat_jid = ?`,
		et.GetTitle(), et.GetDescription(), et.GetMatchedText(), thumb, id, chatJID)
	return err
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9_-]`)

func safeName(s string) string { return unsafeName.ReplaceAllString(s, "_") }

// StorePollVote grava o voto (hashes) de um votante; o mais novo vence.
func (store *MessageStore) StorePollVote(chatJID, pollID, voter string, hashes [][]byte, ts time.Time) error {
	hx := make([]string, 0, len(hashes))
	for _, h := range hashes {
		hx = append(hx, hex.EncodeToString(h))
	}
	b, _ := json.Marshal(hx)
	_, err := store.db.Exec(`INSERT INTO poll_votes (chat_jid, poll_id, voter, options, timestamp)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, poll_id, voter) DO UPDATE SET options = excluded.options, timestamp = excluded.timestamp
		WHERE excluded.timestamp >= poll_votes.timestamp`,
		chatJID, pollID, voter, string(b), ts)
	return err
}

// handlePollVote decifra um PollUpdateMessage e grava o voto. true = era voto
// (decifrado ou não): quem chama sai, voto não é mensagem da conversa.
func handlePollVote(client *whatsmeow.Client, store *MessageStore, chatJID, voter string, ev *events.Message, logger waLog.Logger) bool {
	pu := ev.Message.GetPollUpdateMessage()
	if pu == nil {
		return false
	}
	vote, err := client.DecryptPollVote(context.Background(), ev)
	if err != nil {
		logger.Warnf("voto de enquete não decifrado (%s): %v", ev.Info.ID, err)
		return true
	}
	if err := store.StorePollVote(chatJID, pu.GetPollCreationMessageKey().GetID(), voter, vote.GetSelectedOptions(), ev.Info.Timestamp); err != nil {
		logger.Warnf("Failed to store poll vote: %v", err)
	}
	return true
}

// storeHistoryPollUpdates: no history sync os votos vêm já decifrados, pendurados
// na própria enquete (WebMessageInfo.PollUpdates).
func storeHistoryPollUpdates(store *MessageStore, chatJID, ourUser string, wmi *waProto.WebMessageInfo) {
	for _, pu := range wmi.GetPollUpdates() {
		k := pu.GetPollUpdateMessageKey()
		voter := ""
		switch {
		case k.GetFromMe():
			voter = ourUser
		case k.GetParticipant() != "":
			if j, err := types.ParseJID(k.GetParticipant()); err == nil {
				voter = j.User
			}
		default:
			if j, err := types.ParseJID(chatJID); err == nil {
				voter = j.User
			}
		}
		if voter == "" {
			continue
		}
		ts := time.UnixMilli(pu.GetSenderTimestampMS())
		_ = store.StorePollVote(chatJID, wmi.GetKey().GetID(), voter, pu.GetVote().GetSelectedOptions(), ts)
	}
}

// --- envio ---

type richRequest struct {
	Recipient string `json:"recipient"`
	Kind      string `json:"kind"` // poll | vote | location | contact
	Manual    bool   `json:"manual,omitempty"`
	Poll      *struct {
		Name       string   `json:"name"`
		Options    []string `json:"options"`
		Selectable int      `json:"selectable"`
	} `json:"poll,omitempty"`
	Vote *struct {
		PollID  string   `json:"poll_id"`
		Options []string `json:"options"`
	} `json:"vote,omitempty"`
	Location *struct {
		Lat     float64 `json:"lat"`
		Lng     float64 `json:"lng"`
		Name    string  `json:"name"`
		Address string  `json:"address"`
	} `json:"location,omitempty"`
	Contact *struct {
		Name  string `json:"name"`
		Phone string `json:"phone"`
		Vcard string `json:"vcard"`
	} `json:"contact,omitempty"`
}

// vcardFor monta o vCard mínimo que o WhatsApp lê (waid = número no botão "Conversar").
func vcardFor(name, phone string) string {
	digits := regexp.MustCompile(`\D`).ReplaceAllString(phone, "")
	return "BEGIN:VCARD\nVERSION:3.0\nFN:" + name + "\nTEL;type=CELL;waid=" + digits + ":+" + digits + "\nEND:VCARD"
}

// buildRich valida o pedido e monta a mensagem. Puro (sem rede) para o teste.
func buildRich(client *whatsmeow.Client, req richRequest) (*waProto.Message, error) {
	switch req.Kind {
	case "poll":
		p := req.Poll
		if p == nil || strings.TrimSpace(p.Name) == "" || len(p.Options) < 2 || len(p.Options) > 12 {
			return nil, fmt.Errorf("enquete precisa de pergunta e de 2 a 12 opções")
		}
		seen := map[string]bool{}
		for _, o := range p.Options {
			if strings.TrimSpace(o) == "" || seen[o] {
				return nil, fmt.Errorf("opções da enquete não podem ser vazias nem repetidas")
			}
			seen[o] = true
		}
		return client.BuildPollCreation(p.Name, p.Options, p.Selectable), nil
	case "location":
		l := req.Location
		if l == nil || l.Lat < -90 || l.Lat > 90 || l.Lng < -180 || l.Lng > 180 || (l.Lat == 0 && l.Lng == 0) {
			return nil, fmt.Errorf("localização inválida")
		}
		return &waProto.Message{LocationMessage: &waProto.LocationMessage{
			DegreesLatitude: proto.Float64(l.Lat), DegreesLongitude: proto.Float64(l.Lng),
			Name: proto.String(l.Name), Address: proto.String(l.Address)}}, nil
	case "contact":
		c := req.Contact
		if c == nil || strings.TrimSpace(c.Name) == "" || (c.Vcard == "" && strings.TrimSpace(c.Phone) == "") {
			return nil, fmt.Errorf("contato precisa de nome e telefone")
		}
		vc := c.Vcard
		if vc == "" {
			vc = vcardFor(c.Name, c.Phone)
		}
		return &waProto.Message{ContactMessage: &waProto.ContactMessage{
			DisplayName: proto.String(c.Name), Vcard: proto.String(vc)}}, nil
	}
	return nil, fmt.Errorf("kind inválido: %q", req.Kind)
}

func sendRich(client *whatsmeow.Client, store *MessageStore, req richRequest) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}
	chat, err := parseRecipientJID(req.Recipient)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err)
	}
	ourUser := client.Store.ID.User
	if req.Kind == "vote" {
		// Voto é um toque, como a reação: vale fora da janela de horário.
		v := req.Vote
		if v == nil || v.PollID == "" {
			return false, "vote.poll_id é obrigatório"
		}
		fromMe, sender, ok := store.GetMessageMeta(v.PollID, chat.String())
		if !ok {
			return false, "enquete não está no histórico local"
		}
		info := &types.MessageInfo{MessageSource: types.MessageSource{
			Chat: chat, IsFromMe: fromMe, IsGroup: chat.Server == types.GroupServer,
			Sender: targetSenderJID(chat, fromMe, sender)}, ID: types.MessageID(v.PollID)}
		if fromMe {
			info.Sender = client.Store.ID.ToNonAD()
		}
		// O voto é cifrado com (nosso id, autor da enquete). Quem recebe decifra com o
		// LID de quem votou: cifrar pelo telefone dava "message authentication failed"
		// (prova real 20/11). Com o autor em LID, o whatsmeow cifra com o nosso LID.
		if info.Sender.Server == types.DefaultUserServer {
			if fromMe {
				if lid := client.Store.GetLID(); !lid.IsEmpty() {
					info.Sender = lid.ToNonAD()
				}
			} else if lid, err := client.Store.LIDs.GetLIDForPN(context.Background(), info.Sender); err == nil && !lid.IsEmpty() {
				info.Sender = lid
			}
		}
		msg, err := client.BuildPollVote(context.Background(), info, v.Options)
		if err != nil {
			return false, fmt.Sprintf("Error building vote: %v", err)
		}
		resp, err := client.SendMessage(context.Background(), chat, msg)
		if err != nil {
			return false, fmt.Sprintf("Error sending vote: %v", err)
		}
		chatJID := resolveJID(client, chat).ToNonAD().String()
		if err := store.StorePollVote(chatJID, v.PollID, ourUser, whatsmeow.HashPollOptions(v.Options), resp.Timestamp); err != nil {
			fmt.Printf("Warning: vote sent but not stored locally: %v\n", err)
		}
		return true, "ok"
	}
	if !req.Manual && !whatsappSendAllowedAt(time.Now()) {
		return false, whatsappQuietHoursMessage()
	}
	msg, err := buildRich(client, req)
	if err != nil {
		return false, err.Error()
	}
	if err := store.prepareEphemeral(resolveJID(client, chat).ToNonAD().String(), msg, false); err != nil {
		return false, err.Error()
	}
	resp, err := client.SendMessage(context.Background(), chat, msg)
	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err)
	}
	// Mesma gravação do sendWhatsAppMessage: o whatsmeow não ecoa o que nós mandamos.
	chatJID := resolveJID(client, chat).ToNonAD().String()
	if err := store.recordExpiration(chatJID, resp.ID, msg, resp.Timestamp); err != nil {
		return false, fmt.Sprintf("message sent, expiry storage: %v", err)
	}
	if err := store.TouchChat(chatJID, chat.User, resp.Timestamp); err != nil {
		fmt.Printf("Warning: message sent but chat not touched: %v\n", err)
	}
	if err := store.StoreMessage(resp.ID, chatJID, ourUser, extractTextContent(msg), resp.Timestamp, true,
		"", "", "", nil, nil, nil, 0, "", "", ""); err == nil {
		_ = store.SetRich(resp.ID, chatJID, msg)
	} else {
		fmt.Printf("Warning: message sent but not stored locally: %v\n", err)
	}
	return true, string(resp.ID)
}

func registerRichRoutes(mux *http.ServeMux, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/send_rich", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req richRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Recipient == "" {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		ok, msg := sendRich(client, store, req)
		w.Header().Set("Content-Type", "application/json")
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(SendMessageResponse{Success: ok, Message: msg})
	})
}

// --- prévia de link no envio ---

var firstURL = regexp.MustCompile(`https?://[^\s<>"]+`)

type linkMeta struct{ Title, Desc, Image string }

var metaTag = regexp.MustCompile(`(?is)<meta\s[^>]*>`)
var attrRe = regexp.MustCompile(`(?is)(property|name|content)\s*=\s*("([^"]*)"|'([^']*)')`)
var titleTag = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)

// parseOG tira og:title/description/image (com fallback em <title> e description).
func parseOG(page string) linkMeta {
	var m linkMeta
	desc := ""
	for _, tag := range metaTag.FindAllString(page, -1) {
		key, val := "", ""
		for _, a := range attrRe.FindAllStringSubmatch(tag, -1) {
			v := a[3] + a[4]
			if strings.EqualFold(a[1], "content") {
				val = v
			} else {
				key = strings.ToLower(v)
			}
		}
		val = strings.TrimSpace(html.UnescapeString(val))
		switch key {
		case "og:title", "twitter:title":
			if m.Title == "" {
				m.Title = val
			}
		case "og:description", "twitter:description":
			if m.Desc == "" {
				m.Desc = val
			}
		case "og:image", "twitter:image":
			if m.Image == "" {
				m.Image = val
			}
		case "description":
			desc = val
		}
	}
	if m.Title == "" {
		if t := titleTag.FindStringSubmatch(page); t != nil {
			m.Title = strings.TrimSpace(html.UnescapeString(t[1]))
		}
	}
	if m.Desc == "" {
		m.Desc = desc
	}
	return m
}

var previewHTTP = &http.Client{Timeout: 3 * time.Second}

func fetchLinkMeta(rawURL string) (linkMeta, []byte) {
	req, _ := http.NewRequest("GET", rawURL, nil)
	if req == nil {
		return linkMeta{}, nil
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; WhatsApp/2.23)")
	resp, err := previewHTTP.Do(req)
	if err != nil {
		return linkMeta{}, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "html") {
		return linkMeta{}, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	m := parseOG(string(body))
	if m.Image == "" {
		return m, nil
	}
	if u, err := resp.Request.URL.Parse(m.Image); err == nil {
		m.Image = u.String()
	}
	return m, fetchThumb(m.Image)
}

// fetchThumb baixa a imagem e devolve um JPEG pequeno (lado maior 300 px) para o
// JPEGThumbnail — o WhatsApp mostra a miniatura inline, sem upload.
func fetchThumb(u string) []byte {
	resp, err := previewHTTP.Get(u)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	src, _, err := image.Decode(io.LimitReader(resp.Body, 5<<20))
	if err != nil {
		return nil
	}
	b := src.Bounds()
	scale := 300.0 / float64(max(b.Dx(), b.Dy()))
	if scale > 1 {
		scale = 1
	}
	w, h := max(1, int(float64(b.Dx())*scale)), max(1, int(float64(b.Dy())*scale))
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ { // vizinho mais próximo basta para 300 px
		for x := 0; x < w; x++ {
			dst.Set(x, y, src.At(b.Min.X+int(float64(x)/scale), b.Min.Y+int(float64(y)/scale)))
		}
	}
	var buf bytes.Buffer
	if jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 70}) != nil {
		return nil
	}
	return buf.Bytes()
}

// addLinkPreview: texto com URL sai com o cartão da prévia (título, descrição,
// miniatura), como o celular faz. Página que não responde em 3 s sai sem cartão.
var linkPreviewFetch = fetchLinkMeta

func addLinkPreview(msg *waProto.Message) {
	text := msg.GetConversation()
	if text == "" {
		text = msg.GetExtendedTextMessage().GetText()
	}
	u := firstURL.FindString(text)
	if u == "" {
		return
	}
	u = strings.TrimRight(u, ".,;:!?)")
	m, thumb := linkPreviewFetch(u)
	if m.Title == "" {
		return
	}
	if msg.ExtendedTextMessage == nil {
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{Text: proto.String(text)}
		msg.Conversation = nil
	}
	et := msg.ExtendedTextMessage
	et.MatchedText = proto.String(u)
	et.Title = proto.String(m.Title)
	et.Description = proto.String(m.Desc)
	et.PreviewType = waProto.ExtendedTextMessage_IMAGE.Enum()
	if len(thumb) > 0 {
		et.JPEGThumbnail = thumb
	} else {
		et.PreviewType = waProto.ExtendedTextMessage_NONE.Enum()
	}
}
