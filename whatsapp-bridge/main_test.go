package main

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Revogação ("apagar para todos") marca revoked_at na linha e a deixa lá; mensagem comum
// não é tratada como revogação; a segunda revogação do mesmo alvo não anda o horário.
func TestApplyRevoke(t *testing.T) {
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	chat := "5527999999999@s.whatsapp.net"
	t0 := time.Date(2026, 9, 3, 15, 0, 0, 0, time.UTC)
	if err := store.StoreChat(chat, "Fulano", t0); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("m1", chat, "5527999999999", "foto comprometedora", t0, false,
		"image", "IMG.jpg", "https://x", nil, nil, nil, 0, "", "", ""); err != nil {
		t.Fatal(err)
	}

	revoke := func(id string, ts time.Time) *events.Message {
		return &events.Message{
			Info: types.MessageInfo{ID: "r-" + id, Timestamp: ts},
			Message: &waProto.Message{ProtocolMessage: &waProto.ProtocolMessage{
				Type: waProto.ProtocolMessage_REVOKE.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String(id), RemoteJID: proto.String(chat)},
			}},
		}
	}
	plain := &events.Message{Info: types.MessageInfo{ID: "m2"},
		Message: &waProto.Message{Conversation: proto.String("oi")}}

	if applyRevoke(store, chat, plain, waLog.Noop) {
		t.Fatal("mensagem comum tratada como revogação")
	}
	t1 := t0.Add(2 * time.Minute)
	if !applyRevoke(store, chat, revoke("m1", t1), waLog.Noop) {
		t.Fatal("REVOKE não reconhecido")
	}
	var content string
	var revokedAt time.Time
	if err := store.db.QueryRow("SELECT content, revoked_at FROM messages WHERE id='m1'").Scan(&content, &revokedAt); err != nil {
		t.Fatal(err)
	}
	if content != "foto comprometedora" || !revokedAt.Equal(t1) {
		t.Fatalf("linha depois do revoke: content=%q revoked_at=%v (esperado conteúdo intacto e %v)", content, revokedAt, t1)
	}
	// reentrega do mesmo revoke: horário da primeira fica
	applyRevoke(store, chat, revoke("m1", t1.Add(time.Hour)), waLog.Noop)
	store.db.QueryRow("SELECT revoked_at FROM messages WHERE id='m1'").Scan(&revokedAt)
	if !revokedAt.Equal(t1) {
		t.Fatalf("segunda revogação andou o horário: %v", revokedAt)
	}
	// alvo desconhecido: reconhece, não grava nada, não explode
	if !applyRevoke(store, chat, revoke("nunca-vi", t1), waLog.Noop) {
		t.Fatal("REVOKE de alvo desconhecido não reconhecido")
	}
	// reentrega da mensagem original (UPSERT) não apaga a marca
	store.StoreMessage("m1", chat, "5527999999999", "foto comprometedora", t0, false,
		"image", "IMG.jpg", "https://x", nil, nil, nil, 0, "", "", "")
	var n int
	store.db.QueryRow("SELECT COUNT(*) FROM messages WHERE id='m1' AND revoked_at IS NOT NULL").Scan(&n)
	if n != 1 {
		t.Fatal("reentrega da mensagem apagou revoked_at")
	}
}

// parseGroupJID é o freio de /api/group/leave e /api/group/participants: sair de grupo e
// tirar gente não desfazem, então jid que não é de grupo tem que morrer antes da chamada.
func TestParseGroupJID(t *testing.T) {
	if jid, err := parseGroupJID("120363426638900169@g.us"); err != nil {
		t.Fatalf("grupo válido recusado: %v", err)
	} else if jid.User != "120363426638900169" || jid.Server != "g.us" {
		t.Fatalf("grupo válido parseado errado: %s", jid)
	}
	// número de pessoa no lugar do grupo: o engano que custa caro
	for _, raw := range []string{
		"",                             // campo esquecido
		"5527998372363@s.whatsapp.net", // conversa de pessoa
		"5527998372363",                // número solto (parseRecipientJID aceitaria)
		"120363426638900169",           // id do grupo sem o @g.us
		"status@broadcast",             // não é grupo
	} {
		if _, err := parseGroupJID(raw); err == nil {
			t.Fatalf("parseGroupJID(%q) passou, devia recusar", raw)
		}
	}
}

// Duas mídias no mesmo segundo ganham o mesmo nome na chegada; a segunda não pode devolver
// o arquivo da primeira (19/09/2026).
func TestMediaLocalPathSameSecondCollision(t *testing.T) {
	dir := t.TempDir()
	first, second := []byte("print da entrada de 100"), []byte("print da entrada de 200")
	sum1, sum2 := sha256.Sum256(first), sha256.Sum256(second)
	name := "image_20260919_093613.jpg"
	base := filepath.Join(dir, name)

	if got := mediaLocalPath(dir, name, "AAA", sum1[:]); got != base {
		t.Fatalf("nada em disco: esperava o caminho padrão, veio %s", got)
	}
	if err := os.WriteFile(base, first, 0644); err != nil {
		t.Fatal(err)
	}
	if got := mediaLocalPath(dir, name, "AAA", sum1[:]); got != base {
		t.Fatalf("arquivo da própria mensagem: esperava o caminho padrão, veio %s", got)
	}
	want := filepath.Join(dir, "image_20260919_093613_BBB.jpg")
	if got := mediaLocalPath(dir, name, "BBB", sum2[:]); got != want {
		t.Fatalf("colisão: esperava %s, veio %s", want, got)
	}
	if got := mediaLocalPath(dir, name, "BBB", nil); got != base {
		t.Fatalf("sem sha256 no store: esperava o caminho padrão, veio %s", got)
	}
}

func TestStickerMessageIsAStickerNotAnImage(t *testing.T) {
	m := stickerMessage(whatsmeow.UploadResponse{URL: "u", DirectPath: "/d", FileLength: 9})
	if m.GetMimetype() != "image/webp" || m.GetWidth() != 512 || m.GetHeight() != 512 || m.GetIsAnimated() {
		t.Fatalf("figurinha errada: %+v", m)
	}
	if m.GetURL() != "u" || m.GetDirectPath() != "/d" || m.GetFileLength() != 9 {
		t.Fatalf("upload não passou para a figurinha: %+v", m)
	}
	kind, name, _, _, _, _, _ := extractMediaInfo(&waProto.Message{StickerMessage: m})
	if kind != "sticker" || !strings.HasSuffix(name, ".webp") {
		t.Fatalf("o store leria como %q %q, não como figurinha", kind, name)
	}
}

// Conversa partida LID x telefone vira uma só: mensagens e reações migram, a cópia
// repetida (mesmo id nos dois lados) some, o chat LID sai e o horário fica o mais novo.
func TestMergeChat(t *testing.T) {
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lid, pn := "209796401733712@lid", "556492149026@s.whatsapp.net"
	t0 := time.Date(2026, 11, 9, 23, 53, 0, 0, time.UTC)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.StoreChat(pn, "Kalleo", t0))
	must(store.StoreChat(lid, "209796401733712", t0.Add(time.Minute)))
	must(store.StoreMessage("A", pn, "556492149026", "oi", t0, false, "", "", "", nil, nil, nil, 0, "", "", ""))
	must(store.StoreMessage("B", lid, "me", "boa noite", t0.Add(time.Minute), true, "", "", "", nil, nil, nil, 0, "", "", ""))
	must(store.StoreMessage("A", lid, "556492149026", "oi", t0, false, "", "", "", nil, nil, nil, 0, "", "", ""))
	must(store.StoreReaction(lid, "B", "556492149026", "👍", t0, false))
	must(store.SetReceipt(lid, "B", "556492149026", 3, t0))

	n, err := store.MergeChat(lid, pn)
	must(err)
	if n != 1 {
		t.Fatalf("moved=%d, want 1", n)
	}
	var msgs, chats, reacts, reads int
	store.db.QueryRow("SELECT count(*) FROM messages WHERE chat_jid=?", pn).Scan(&msgs)
	store.db.QueryRow("SELECT count(*) FROM chats").Scan(&chats)
	store.db.QueryRow("SELECT count(*) FROM reactions WHERE chat_jid=?", pn).Scan(&reacts)
	store.db.QueryRow("SELECT count(*) FROM receipts WHERE chat_jid=?", pn).Scan(&reads)
	if msgs != 2 || chats != 1 || reacts != 1 || reads != 1 {
		t.Fatalf("msgs=%d chats=%d reacts=%d reads=%d, want 2/1/1/1", msgs, chats, reacts, reads)
	}
	var left int
	store.db.QueryRow("SELECT count(*) FROM messages WHERE chat_jid=?", lid).Scan(&left)
	if left != 0 {
		t.Fatalf("sobrou %d no LID", left)
	}
	if n, err := store.MergeChat(lid, pn); err != nil || n != 0 {
		t.Fatalf("2ª fusão: n=%d err=%v", n, err)
	}
}

func TestForwardScore(t *testing.T) {
	txt := func(fw bool, score uint32) *waProto.Message {
		return &waProto.Message{ExtendedTextMessage: &waProto.ExtendedTextMessage{
			Text:        proto.String("oi"),
			ContextInfo: &waProto.ContextInfo{IsForwarded: proto.Bool(fw), ForwardingScore: proto.Uint32(score)}}}
	}
	cases := []struct {
		name string
		msg  *waProto.Message
		want int
	}{
		{"texto puro", &waProto.Message{Conversation: proto.String("oi")}, 0},
		{"não encaminhada", txt(false, 0), 0},
		{"encaminhada sem score", txt(true, 0), 1},
		{"encaminhada com frequência", txt(true, 5), 5},
		{"imagem encaminhada", &waProto.Message{ImageMessage: &waProto.ImageMessage{
			ContextInfo: &waProto.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(2)}}}, 2},
		{"efêmera embrulhada", &waProto.Message{EphemeralMessage: &waProto.FutureProofMessage{Message: txt(true, 1)}}, 1},
	}
	for _, c := range cases {
		if got := forwardScore(c.msg); got != c.want {
			t.Errorf("%s: forwardScore = %d, want %d", c.name, got, c.want)
		}
	}
}

func TestSetForwardedNaoApagaNaReentrega(t *testing.T) {
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	chat := "5527999999999@s.whatsapp.net"
	t0 := time.Date(2026, 11, 20, 11, 48, 0, 0, time.UTC)
	if err := store.StoreChat(chat, "Fulano", t0); err != nil {
		t.Fatal(err)
	}
	put := func() {
		if err := store.StoreMessage("f1", chat, "5527999999999", "msg do cliente", t0, false,
			"", "", "", nil, nil, nil, 0, "", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	put()
	if err := store.SetForwarded("f1", chat, 5); err != nil {
		t.Fatal(err)
	}
	put() // reentrega
	_ = store.SetForwarded("f1", chat, 0)
	var got int
	if err := store.db.QueryRow(`SELECT IFNULL(forwarded,0) FROM messages WHERE id='f1'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 5 {
		t.Fatalf("forwarded = %d, want 5", got)
	}
}
