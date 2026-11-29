package main

// Modo `cloud` (WHATSAPP_MODE=cloud): o número conectado pela conexão OFICIAL da Meta (Cloud API).
// Mesmo binário, mesmo store (NewMessageStore) e mesmas rotas HTTP que o Clauditor do computador
// já usa com a ponte do QR, para a caixa, as regras e o agente não saberem a diferença. O que muda
// é a origem: em vez do whatsmeow, a ponte busca no servidor do Clauditor a fila que o webhook da
// Meta encheu (GET .../events → grava → POST .../ack) e manda pelo servidor, que guarda o token do
// número. Decisão: clauditor/web/docs/decisoes/whatsapp-oficial.md.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const cloudPollEvery = 3 * time.Second

type cloudEvent struct {
	Seq      int64  `json:"seq"`
	Kind     string `json:"kind"`
	ID       string `json:"id"`
	Chat     string `json:"chat"`
	FromMe   bool   `json:"from_me"`
	Ts       int64  `json:"ts"`
	Type     string `json:"type"`
	Text     string `json:"text"`
	Name     string `json:"name"`
	ReplyTo  string `json:"reply_to"`
	MediaID  string `json:"media_id"`
	Mime     string `json:"mime"`
	Filename string `json:"filename"`
	Target   string `json:"target"`
	Status   string `json:"status"`
	Error    string `json:"error"`
}

type cloudNumber struct {
	ID    int64  `json:"id"`
	Phone string `json:"phone"`
	Name  string `json:"name"`
	State string `json:"state"`
	Error string `json:"error"`
}

type cloudBridge struct {
	api, token, number string
	machine            string // o servidor amarra o token a um computador: sem o header leva 409
	store              *MessageStore
	hc                 *http.Client

	mu      sync.Mutex
	lastOK  time.Time
	lastErr string
	info    cloudNumber
}

func cloudDigits(s string) string {
	s = strings.SplitN(s, "@", 2)[0]
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func cloudJID(chat string) string { return cloudDigits(chat) + "@s.whatsapp.net" }

func (c *cloudBridge) url(path string) string {
	return strings.TrimRight(c.api, "/") + "/engine/wa-cloud/" + c.number + path
}

// do chama o servidor do Clauditor; devolve o corpo ou um erro com a frase que ele mandou.
func (c *cloudBridge) do(req *http.Request) ([]byte, error) {
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if c.machine != "" {
		req.Header.Set("X-Clauditor-Machine", c.machine)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("o servidor do Clauditor não respondeu agora")
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if resp.StatusCode >= 300 {
		var e struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		json.Unmarshal(body, &e)
		msg := e.Error
		if msg == "" {
			msg = e.Message
		}
		if msg == "" {
			msg = fmt.Sprintf("o servidor do Clauditor recusou (HTTP %d)", resp.StatusCode)
		}
		return body, fmt.Errorf("%s", msg)
	}
	return body, nil
}

func (c *cloudBridge) setErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.lastOK, c.lastErr = time.Now(), ""
	} else {
		c.lastErr = err.Error()
	}
}

// pullOnce busca a fila, grava no store e confirma só o que gravou.
func (c *cloudBridge) pullOnce() (int, error) {
	req, _ := http.NewRequest(http.MethodGet, c.url("/events"), nil)
	body, err := c.do(req)
	if err != nil {
		return 0, err
	}
	var r struct {
		Events []cloudEvent `json:"events"`
		Number cloudNumber  `json:"number"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return 0, fmt.Errorf("resposta inválida do servidor: %v", err)
	}
	c.mu.Lock()
	c.info = r.Number
	c.mu.Unlock()
	var seqs []int64
	for _, ev := range r.Events {
		if err := c.apply(ev); err != nil {
			fmt.Printf("[cloud] evento %d não gravou: %v\n", ev.Seq, err)
			continue // fica na fila; a próxima busca tenta de novo
		}
		seqs = append(seqs, ev.Seq)
	}
	if len(seqs) > 0 {
		b, _ := json.Marshal(map[string]interface{}{"seqs": seqs})
		req, _ := http.NewRequest(http.MethodPost, c.url("/ack"), bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		if _, err := c.do(req); err != nil {
			return len(seqs), fmt.Errorf("confirmação falhou: %v", err)
		}
	}
	return len(r.Events), nil
}

func (c *cloudBridge) ownPhone() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloudDigits(c.info.Phone)
}

func cloudExt(mimeType, typ string) string {
	// as que o Clauditor reconhece pela extensão (o mime.ExtensionsByType dá .jfif/.oga)
	switch strings.TrimSpace(strings.SplitN(mimeType, ";", 2)[0]) {
	case "image/jpeg":
		return ".jpg"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg":
		return ".mp3"
	case "video/mp4":
		return ".mp4"
	case "application/pdf":
		return ".pdf"
	}
	if exts, _ := mime.ExtensionsByType(strings.SplitN(mimeType, ";", 2)[0]); len(exts) > 0 {
		return exts[0]
	}
	switch typ {
	case "audio":
		return ".ogg"
	case "image":
		return ".jpg"
	case "video":
		return ".mp4"
	case "sticker":
		return ".webp"
	}
	return ".bin"
}

func (c *cloudBridge) apply(ev cloudEvent) error {
	if ev.Chat == "" || ev.ID == "" {
		return nil
	}
	jid := cloudJID(ev.Chat)
	ts := time.Unix(ev.Ts, 0)
	if ev.Ts == 0 {
		ts = time.Now()
	}
	switch ev.Kind {
	case "status":
		switch ev.Status {
		case "sent":
			return c.store.SetAck(ev.ID, jid, 1)
		case "delivered":
			return c.store.SetAck(ev.ID, jid, 2)
		case "read", "played":
			return c.store.SetAck(ev.ID, jid, 3)
		case "failed":
			// não morre calado: a bolha da mensagem diz que não chegou e por quê
			_, err := c.store.db.Exec(`UPDATE messages SET content = content || ? WHERE id = ? AND chat_jid = ? AND is_from_me = 1`,
				"\n[não entregue: "+ev.Error+"]", ev.ID, jid)
			return err
		}
		return nil
	case "message":
		sender := cloudDigits(ev.Chat)
		if ev.FromMe {
			sender = c.ownPhone()
		}
		if ev.Type == "reaction" {
			return c.store.StoreReaction(jid, ev.Target, sender, ev.Text, ts, ev.FromMe)
		}
		if ev.Name != "" && !ev.FromMe {
			c.store.StoreChat(jid, ev.Name, ts)
		} else {
			c.store.TouchChat(jid, sender, ts)
		}
		mediaType, filename, url := "", "", ""
		if ev.MediaID != "" {
			mediaType, url = ev.Type, "cloud:"+ev.MediaID
			filename = filepath.Base(ev.Filename)
			if filename == "" || filename == "." {
				filename = ev.MediaID + cloudExt(ev.Mime, ev.Type)
			}
		}
		return c.store.StoreMessage(ev.ID, jid, sender, ev.Text, ts, ev.FromMe, mediaType, filename, url,
			nil, nil, nil, 0, ev.ReplyTo, "", "")
	}
	return nil
}

// send manda texto ou arquivo pelo servidor e devolve o id da Meta.
func (c *cloudBridge) send(to, text, mediaPath, replyTo string) (string, error) {
	var req *http.Request
	if mediaPath != "" {
		f, err := os.Open(mediaPath)
		if err != nil {
			return "", fmt.Errorf("arquivo não encontrado: %v", err)
		}
		defer f.Close()
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.WriteField("to", to)
		mw.WriteField("text", text)
		mw.WriteField("reply_to", replyTo)
		h := make(map[string][]string)
		ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(mediaPath)))
		if ct == "" {
			ct = "application/octet-stream"
		}
		h["Content-Disposition"] = []string{fmt.Sprintf(`form-data; name="file"; filename=%q`, filepath.Base(mediaPath))}
		h["Content-Type"] = []string{ct}
		part, _ := mw.CreatePart(h)
		io.Copy(part, f)
		mw.Close()
		req, _ = http.NewRequest(http.MethodPost, c.url("/send"), &buf)
		req.Header.Set("Content-Type", mw.FormDataContentType())
	} else {
		b, _ := json.Marshal(map[string]string{"to": to, "text": text, "reply_to": replyTo})
		req, _ = http.NewRequest(http.MethodPost, c.url("/send"), bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
	}
	body, err := c.do(req)
	if err != nil {
		return "", err
	}
	var r struct {
		ID string `json:"id"`
	}
	json.Unmarshal(body, &r)
	if r.ID == "" {
		return "", fmt.Errorf("o servidor não devolveu o id da mensagem")
	}
	return r.ID, nil
}

func (c *cloudBridge) read(messageID string, typing bool) error {
	b, _ := json.Marshal(map[string]interface{}{"message_id": messageID, "typing": typing})
	req, _ := http.NewRequest(http.MethodPost, c.url("/read"), bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	_, err := c.do(req)
	return err
}

func cloudMediaType(path string) string {
	ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(path)))
	switch {
	case strings.HasPrefix(ct, "image/"):
		return "image"
	case strings.HasPrefix(ct, "audio/"):
		return "audio"
	case strings.HasPrefix(ct, "video/"):
		return "video"
	}
	return "document"
}

func cloudJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func (c *cloudBridge) mux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		live := c.info.State == "live" || c.info.State == ""
		cloudJSON(w, 200, map[string]interface{}{"success": true, "mode": "cloud", "account": c.info.Name,
			"connected": live && time.Since(c.lastOK) < time.Minute, "logged_in": live && c.info.ID != 0,
			"jid": cloudJID(c.info.Phone), "error": firstNonEmptyStr(c.info.Error, c.lastErr)})
	})
	mux.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		var req SendMessageRequest
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&req) != nil || req.Recipient == "" {
			cloudJSON(w, 400, map[string]interface{}{"success": false, "message": "pedido inválido"})
			return
		}
		if strings.HasSuffix(req.Recipient, "@g.us") {
			cloudJSON(w, 501, map[string]interface{}{"success": false, "message": "A conexão oficial do WhatsApp não manda mensagem em grupo."})
			return
		}
		paths := req.MediaPaths
		if req.MediaPath != "" {
			paths = append([]string{req.MediaPath}, paths...)
		}
		jid := cloudJID(req.Recipient)
		send := func(text, path string) (string, error) {
			id, err := c.send(req.Recipient, text, path, req.ReplyTo)
			if err != nil {
				return "", err
			}
			mt, fn := "", ""
			if path != "" {
				mt, fn = cloudMediaType(path), filepath.Base(path)
			}
			c.store.TouchChat(jid, cloudDigits(req.Recipient), time.Now())
			c.store.StoreMessage(id, jid, c.ownPhone(), text, time.Now(), true, mt, fn, "", nil, nil, nil, 0, req.ReplyTo, "", "")
			return id, nil
		}
		var id string
		var err error
		if len(paths) == 0 {
			id, err = send(req.Message, "")
		}
		for i, p := range paths {
			text := ""
			if i == 0 {
				text = req.Message // legenda só na primeira, como no álbum da ponte do QR
			}
			if id, err = send(text, p); err != nil {
				break
			}
		}
		if err != nil {
			cloudJSON(w, 500, map[string]interface{}{"success": false, "message": err.Error()})
			return
		}
		cloudJSON(w, 200, map[string]interface{}{"success": true, "message": "enviada pela conexão oficial", "id": id})
	})
	mux.HandleFunc("/api/read", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Recipient  string   `json:"recipient"`
			MessageIDs []string `json:"message_ids"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.MessageIDs) == 0 {
			cloudJSON(w, 400, map[string]interface{}{"success": false, "message": "pedido inválido"})
			return
		}
		// a Meta marca como lidas todas as anteriores da conversa junto com a última
		if err := c.read(req.MessageIDs[len(req.MessageIDs)-1], false); err != nil {
			cloudJSON(w, 500, map[string]interface{}{"success": false, "message": err.Error()})
			return
		}
		cloudJSON(w, 200, map[string]interface{}{"success": true, "message": "lida"})
	})
	mux.HandleFunc("/api/presence", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Recipient string `json:"recipient"`
			State     string `json:"state"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.State != "composing" {
			cloudJSON(w, 200, map[string]interface{}{"success": true, "message": "sem efeito na conexão oficial"})
			return
		}
		// o "digitando" da Meta vai junto do lido da última mensagem DELA
		var last string
		c.store.db.QueryRow(`SELECT id FROM messages WHERE chat_jid = ? AND is_from_me = 0 ORDER BY timestamp DESC LIMIT 1`,
			cloudJID(req.Recipient)).Scan(&last)
		if last == "" {
			cloudJSON(w, 200, map[string]interface{}{"success": true, "message": "sem mensagem dela para mostrar digitando"})
			return
		}
		if err := c.read(last, true); err != nil {
			cloudJSON(w, 500, map[string]interface{}{"success": false, "message": err.Error()})
			return
		}
		cloudJSON(w, 200, map[string]interface{}{"success": true, "message": "digitando"})
	})
	mux.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		var req DownloadMediaRequest
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.MessageID == "" || req.ChatJID == "" {
			cloudJSON(w, 400, DownloadMediaResponse{Success: false, Message: "pedido inválido"})
			return
		}
		path, fn, err := c.download(req.MessageID, req.ChatJID)
		if err != nil {
			cloudJSON(w, 500, DownloadMediaResponse{Success: false, Message: "Failed to download media: " + err.Error()})
			return
		}
		cloudJSON(w, 200, DownloadMediaResponse{Success: true, Message: "ok", Filename: fn, Path: path})
	})
	mux.HandleFunc("/api/avatar", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "sem foto na conexão oficial", http.StatusNotFound)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		cloudJSON(w, 501, map[string]interface{}{"success": false,
			"message": "A conexão oficial do WhatsApp não faz isto (grupos, apagar, editar, enquete e afins só pelo QR)."})
	})
	return mux
}

func firstNonEmptyStr(v ...string) string {
	for _, s := range v {
		if s != "" {
			return s
		}
	}
	return ""
}

func (c *cloudBridge) download(messageID, chatJID string) (string, string, error) {
	var url, filename string
	if err := c.store.db.QueryRow(`SELECT IFNULL(url,''), IFNULL(filename,'') FROM messages WHERE id = ? AND chat_jid = ?`,
		messageID, chatJID).Scan(&url, &filename); err != nil {
		return "", "", fmt.Errorf("mensagem não encontrada")
	}
	if !strings.HasPrefix(url, "cloud:") {
		return "", "", fmt.Errorf("not a media message")
	}
	dir := filepath.Join(c.store.storeDir, strings.ReplaceAll(chatJID, ":", "_"))
	os.MkdirAll(dir, 0755)
	path := filepath.Join(dir, filepath.Base(filename))
	if st, err := os.Stat(path); err == nil && st.Size() > 0 {
		abs, _ := filepath.Abs(path)
		return abs, filename, nil
	}
	req, _ := http.NewRequest(http.MethodGet, c.url("/media/"+strings.TrimPrefix(url, "cloud:")), nil)
	body, err := c.do(req)
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(path, body, 0644); err != nil {
		return "", "", err
	}
	abs, _ := filepath.Abs(path)
	return abs, filename, nil
}

// runCloud é o main() do modo oficial: store, servidor HTTP local e o laço de busca.
func runCloud(cfg runtimeConfig) {
	c := &cloudBridge{api: os.Getenv("WHATSAPP_CLOUD_API"), token: os.Getenv("WHATSAPP_CLOUD_TOKEN"),
		number: os.Getenv("WHATSAPP_CLOUD_NUMBER"), machine: os.Getenv("WHATSAPP_CLOUD_MACHINE"), hc: &http.Client{Timeout: 60 * time.Second}}
	if c.api == "" || c.token == "" || c.number == "" {
		fmt.Println("[cloud] faltam WHATSAPP_CLOUD_API, WHATSAPP_CLOUD_TOKEN ou WHATSAPP_CLOUD_NUMBER")
		os.Exit(2)
	}
	lock, err := acquireInstanceLock(cfg.StoreDir)
	if err != nil {
		fmt.Printf("[cloud] outra ponte já usa este store: %v\n", err)
		os.Exit(1)
	}
	defer lock.Close()
	store, err := NewMessageStore(cfg.StoreDir)
	if err != nil {
		fmt.Printf("[cloud] store: %v\n", err)
		os.Exit(1)
	}
	c.store = store
	ln, err := net.Listen("tcp", fmt.Sprintf("%s:%d", cfg.BindAddress, cfg.Port))
	if err != nil {
		fmt.Printf("[cloud] porta: %v\n", err)
		os.Exit(1)
	}
	go http.Serve(ln, c.mux())
	fmt.Printf("[cloud] número %s pela conexão oficial em %s:%d\n", c.number, cfg.BindAddress, cfg.Port)
	for {
		n, err := c.pullOnce()
		c.setErr(err)
		if err != nil {
			fmt.Printf("[cloud] busca falhou: %v\n", err)
			time.Sleep(4 * cloudPollEvery)
			continue
		}
		if n >= 100 {
			continue // fila cheia: busca de novo já
		}
		time.Sleep(cloudPollEvery)
	}
}
