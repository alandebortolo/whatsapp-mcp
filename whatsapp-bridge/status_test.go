package main

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

func TestStatusRecipients(t *testing.T) {
	ana := types.NewJID("5527990000001", types.DefaultUserServer)
	bia := types.NewJID("5527990000002", types.DefaultUserServer)
	semNome := types.NewJID("5527990000003", types.DefaultUserServer)
	contacts := map[types.JID]types.ContactInfo{
		ana: {FullName: "Ana"}, bia: {FullName: "Bia"}, semNome: {PushName: "x"},
	}
	if got, err := statusRecipients("", nil, contacts); err != nil || got != nil {
		t.Fatalf("padrão devia ficar com a privacidade do celular (nil), veio %v %v", got, err)
	}
	if _, err := statusRecipients("only", nil, contacts); err == nil {
		t.Fatal("only sem ninguém tem que recusar")
	}
	got, err := statusRecipients("only", []string{"5527990000001", "5527990000001@s.whatsapp.net", " "}, nil)
	if err != nil || len(got) != 1 || got[0] != ana {
		t.Fatalf("only devia deduplicar em [ana], veio %v %v", got, err)
	}
	got, err = statusRecipients("except", []string{"5527990000001"}, contacts)
	if err != nil || len(got) != 1 || got[0] != bia {
		t.Fatalf("except devia sobrar só a Bia (sem nome não é contato), veio %v %v", got, err)
	}
	if _, err := statusRecipients("only", []string{"120363426638900169@g.us"}, nil); err == nil {
		t.Fatal("grupo não pode ser destinatário de status")
	}
	if _, err := statusRecipients("todos", nil, nil); err == nil {
		t.Fatal("audience desconhecido tem que recusar")
	}
}

// O envio com lista depende de dois internos do whatsmeow; atualização que os tire tem
// de quebrar aqui, não no meio de um status do cliente.
func TestStatusInternalsStillThere(t *testing.T) {
	c := &whatsmeow.Client{}
	mu, err := clientSendLock(c)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	mu.Unlock()
	if _, err := sendGroupMethod(c); err != nil {
		t.Fatal(err)
	}
}

func TestQuoteForReplyFindsStatus(t *testing.T) {
	store, err := NewMessageStore(filepath.Join(t.TempDir(), "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	st := types.StatusBroadcastJID.String()
	now := time.Now()
	store.StoreChat(st, "status", now)
	store.StoreChat("5527990000001@s.whatsapp.net", "Ana", now)
	store.StoreMessage("S1", st, "5527990000001", "", now, false, "image", "a.jpg", "", nil, nil, nil, 0, "", "", "")
	store.StoreMessage("M1", "5527990000001@s.whatsapp.net", "5527990000001", "oi", now, false, "", "", "", nil, nil, nil, 0, "", "", "")

	if _, _, text, remote, ok := store.quoteForReply("M1", "5527990000001@s.whatsapp.net"); !ok || remote != "" || text != "oi" {
		t.Fatalf("citação comum mudou: %q %q %v", text, remote, ok)
	}
	fromMe, sender, text, remote, ok := store.quoteForReply("S1", "5527990000001@s.whatsapp.net")
	if !ok || remote != st || sender != "5527990000001" || fromMe || text != "Status" {
		t.Fatalf("resposta a status: ok=%v remote=%q sender=%q text=%q", ok, remote, sender, text)
	}
	if _, _, _, _, ok := store.quoteForReply("NADA", "5527990000001@s.whatsapp.net"); ok {
		t.Fatal("id desconhecido devia falhar")
	}
}
