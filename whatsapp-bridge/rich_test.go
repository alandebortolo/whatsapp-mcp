package main

import (
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

func richStore(t *testing.T) (*MessageStore, string) {
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	chat := "5527999999999@s.whatsapp.net"
	if err := store.StoreChat(chat, "Fulano", time.Now()); err != nil {
		t.Fatal(err)
	}
	return store, chat
}

func TestSetRichLinkPreviewEPollSobrevivemReentrega(t *testing.T) {
	store, chat := richStore(t)
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	link := &waProto.Message{ExtendedTextMessage: &waProto.ExtendedTextMessage{
		Text: proto.String("olha https://x.com/a"), MatchedText: proto.String("https://x.com/a"),
		Title: proto.String("Título X"), Description: proto.String("desc"), JPEGThumbnail: []byte{0xff, 0xd8, 1}}}
	poll := &waProto.Message{PollCreationMessageV3: &waProto.PollCreationMessage{
		Name: proto.String("Almoço?"), SelectableOptionsCount: proto.Uint32(1),
		Options: []*waProto.PollCreationMessage_Option{{OptionName: proto.String("Sim")}, {OptionName: proto.String("Não")}}}}
	for id, m := range map[string]*waProto.Message{"l1": link, "p1": poll} {
		if err := store.StoreMessage(id, chat, "5527", extractTextContent(m), t0, false, "", "", "", nil, nil, nil, 0, "", "", ""); err != nil {
			t.Fatal(err)
		}
		if err := store.SetRich(id, chat, m); err != nil {
			t.Fatal(err)
		}
		// reentrega pobre (sem prévia) não apaga
		_ = store.StoreMessage(id, chat, "5527", "x", t0, false, "", "", "", nil, nil, nil, 0, "", "", "")
		_ = store.SetRich(id, chat, &waProto.Message{Conversation: proto.String("x")})
	}
	var title, url, thumb, pj string
	store.db.QueryRow(`SELECT link_title, link_url, IFNULL(link_thumb,'') FROM messages WHERE id='l1'`).Scan(&title, &url, &thumb)
	if title != "Título X" || url != "https://x.com/a" || thumb == "" {
		t.Fatalf("prévia = %q %q %q", title, url, thumb)
	}
	store.db.QueryRow(`SELECT poll FROM messages WHERE id='p1'`).Scan(&pj)
	if pj != `{"name":"Almoço?","options":["Sim","Não"],"selectable":1}` {
		t.Fatalf("poll = %s", pj)
	}
}

func TestStorePollVoteUltimoVence(t *testing.T) {
	store, chat := richStore(t)
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	store.StorePollVote(chat, "p1", "5527", [][]byte{{0xab}}, t0.Add(time.Minute))
	store.StorePollVote(chat, "p1", "5527", [][]byte{{0xcd}}, t0) // atrasado: perde
	var got string
	store.db.QueryRow(`SELECT options FROM poll_votes WHERE poll_id='p1'`).Scan(&got)
	if got != `["ab"]` {
		t.Fatalf("options = %s", got)
	}
}

func TestBuildRichValida(t *testing.T) {
	bad := []richRequest{
		{Kind: "poll"},
		{Kind: "location"},
		{Kind: "contact"},
		{Kind: "xx"},
	}
	for _, r := range bad {
		if _, err := buildRich(nil, r); err == nil {
			t.Errorf("%s vazio deveria falhar", r.Kind)
		}
	}
	r := richRequest{Kind: "contact"}
	r.Contact = &struct {
		Name  string `json:"name"`
		Phone string `json:"phone"`
		Vcard string `json:"vcard"`
	}{Name: "Ana", Phone: "+55 27 99999-0000"}
	m, err := buildRich(nil, r)
	if err != nil || m.GetContactMessage().GetVcard() != "BEGIN:VCARD\nVERSION:3.0\nFN:Ana\nTEL;type=CELL;waid=5527999990000:+5527999990000\nEND:VCARD" {
		t.Fatalf("contato = %v %v", m, err)
	}
	l := richRequest{Kind: "location"}
	l.Location = &struct {
		Lat     float64 `json:"lat"`
		Lng     float64 `json:"lng"`
		Name    string  `json:"name"`
		Address string  `json:"address"`
	}{Lat: -20.3, Lng: -40.3, Name: "Escritório"}
	if m, err := buildRich(nil, l); err != nil || m.GetLocationMessage().GetDegreesLatitude() != -20.3 {
		t.Fatalf("local = %v %v", m, err)
	}
}

func TestParseOGEAddLinkPreview(t *testing.T) {
	m := parseOG(`<html><head><title>Fallback</title><meta property="og:title" content="Loja &amp; Cia">
<meta name='description' content='desc curta'><meta content="/img.png" property="og:image"></head>`)
	if m.Title != "Loja & Cia" || m.Desc != "desc curta" || m.Image != "/img.png" {
		t.Fatalf("parseOG = %+v", m)
	}
	old := linkPreviewFetch
	defer func() { linkPreviewFetch = old }()
	linkPreviewFetch = func(u string) (linkMeta, []byte) {
		if u != "https://loja.com/p" {
			t.Errorf("url = %q", u)
		}
		return linkMeta{Title: "Loja", Desc: "d"}, []byte{1}
	}
	msg := &waProto.Message{Conversation: proto.String("veja https://loja.com/p.")}
	addLinkPreview(msg)
	et := msg.GetExtendedTextMessage()
	if msg.Conversation != nil || et.GetTitle() != "Loja" || et.GetMatchedText() != "https://loja.com/p" || et.GetText() != "veja https://loja.com/p." || len(et.GetJPEGThumbnail()) != 1 {
		t.Fatalf("addLinkPreview = %v", msg)
	}
	plain := &waProto.Message{Conversation: proto.String("sem link")}
	addLinkPreview(plain)
	if plain.GetConversation() != "sem link" {
		t.Fatal("texto sem link mudou")
	}
}
