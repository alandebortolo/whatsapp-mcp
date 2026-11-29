package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// servidor do Clauditor de mentira: entrega uma fila e registra o ack e o envio
func fakeCloudServer(t *testing.T, events []cloudEvent, acked *[]int64, sent *[]map[string]string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer TOK" || r.Header.Get("X-Clauditor-Machine") != "MAQ" {
			w.WriteHeader(401)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/events"):
			json.NewEncoder(w).Encode(map[string]interface{}{"events": events,
				"number": cloudNumber{ID: 7, Phone: "+1 555 0100", Name: "Teste", State: "live"}})
		case strings.HasSuffix(r.URL.Path, "/ack"):
			var b struct{ Seqs []int64 }
			json.NewDecoder(r.Body).Decode(&b)
			*acked = append(*acked, b.Seqs...)
			w.Write([]byte(`{"ok":true}`))
		case strings.HasSuffix(r.URL.Path, "/send"):
			var b map[string]string
			json.NewDecoder(r.Body).Decode(&b)
			*sent = append(*sent, b)
			if b["to"] == "5527000000000" {
				w.WriteHeader(422)
				w.Write([]byte(`{"ok":false,"error":"Passaram mais de 24 horas desde a última mensagem desta pessoa."}`))
				return
			}
			w.Write([]byte(`{"ok":true,"id":"wamid.OUT"}`))
		case strings.Contains(r.URL.Path, "/media/"):
			w.Write([]byte("OGGDATA"))
		default:
			w.WriteHeader(404)
		}
	}))
}

func TestCloudBridgeIdaEVolta(t *testing.T) {
	var acked []int64
	var sent []map[string]string
	evs := []cloudEvent{
		{Seq: 1, Kind: "message", ID: "wamid.A", Chat: "5527999990000", Ts: 1764300000, Type: "text", Text: "Oi, tem horário?", Name: "Ana"},
		{Seq: 2, Kind: "message", ID: "wamid.B", Chat: "5527999990000", Ts: 1764300005, Type: "audio", MediaID: "9001", Mime: "audio/ogg; codecs=opus"},
		{Seq: 3, Kind: "status", ID: "wamid.OUT", Chat: "5527999990000", Status: "failed", Error: "Número sem WhatsApp"},
	}
	srv := fakeCloudServer(t, evs, &acked, &sent)
	defer srv.Close()
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c := &cloudBridge{api: srv.URL, token: "TOK", machine: "MAQ", number: "7", store: store, hc: srv.Client()}

	// a resposta sai antes do recibo de falha chegar (o status do wamid.OUT tem de achar a linha)
	h := c.mux()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/send", bytes.NewBufferString(`{"recipient":"5527999990000@s.whatsapp.net","message":"Temos sim"}`)))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "wamid.OUT") {
		t.Fatalf("envio: %d %s", rec.Code, rec.Body.String())
	}

	if n, err := c.pullOnce(); err != nil || n != 3 {
		t.Fatalf("pull: n=%d err=%v", n, err)
	}
	if len(acked) != 3 {
		t.Fatalf("ack esperado dos 3, veio %v", acked)
	}
	var name, content, mt, url string
	store.db.QueryRow(`SELECT name FROM chats WHERE jid = ?`, "5527999990000@s.whatsapp.net").Scan(&name)
	store.db.QueryRow(`SELECT content FROM messages WHERE id = 'wamid.A'`).Scan(&content)
	store.db.QueryRow(`SELECT media_type, url FROM messages WHERE id = 'wamid.B'`).Scan(&mt, &url)
	var fn string
	store.db.QueryRow(`SELECT filename FROM messages WHERE id = 'wamid.B'`).Scan(&fn)
	if name != "Ana" || content != "Oi, tem horário?" || mt != "audio" || url != "cloud:9001" || fn != "9001.ogg" {
		t.Fatalf("store: name=%q content=%q mt=%q url=%q fn=%q", name, content, mt, url, fn)
	}
	var out string
	var fromMe bool
	store.db.QueryRow(`SELECT content, is_from_me FROM messages WHERE id = 'wamid.OUT'`).Scan(&out, &fromMe)
	if !fromMe || !strings.Contains(out, "não entregue: Número sem WhatsApp") {
		t.Fatalf("falha de entrega calada: %q fromMe=%v", out, fromMe)
	}

	// mídia: baixa pelo servidor para a pasta do chat
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/download", bytes.NewBufferString(`{"message_id":"wamid.B","chat_jid":"5527999990000@s.whatsapp.net"}`)))
	var d DownloadMediaResponse
	json.Unmarshal(rec.Body.Bytes(), &d)
	if !d.Success || d.Path == "" {
		t.Fatalf("download: %s", rec.Body.String())
	}
	f, _ := http.Dir("/").Open(d.Path)
	got, _ := io.ReadAll(f)
	if string(got) != "OGGDATA" {
		t.Fatalf("bytes: %q", got)
	}

	// recusa da Meta chega como frase, com status de falha, e nada é gravado
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/send", bytes.NewBufferString(`{"recipient":"5527000000000","message":"Oi"}`)))
	if rec.Code != 500 || !strings.Contains(rec.Body.String(), "24 horas") {
		t.Fatalf("recusa: %d %s", rec.Code, rec.Body.String())
	}

	// grupo e o que a API não faz: recusa clara, sem chamar o servidor
	before := len(sent)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/send", bytes.NewBufferString(`{"recipient":"123@g.us","message":"x"}`)))
	if rec.Code != 501 || len(sent) != before {
		t.Fatalf("grupo: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/revoke", bytes.NewBufferString(`{}`)))
	if rec.Code != 501 {
		t.Fatalf("revoke: %d", rec.Code)
	}

	// saúde: conectado depois de uma busca boa, com o jid do número
	c.setErr(nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/health", nil))
	if !strings.Contains(rec.Body.String(), `"connected":true`) || !strings.Contains(rec.Body.String(), "15550100@s.whatsapp.net") {
		t.Fatalf("health: %s", rec.Body.String())
	}
}
