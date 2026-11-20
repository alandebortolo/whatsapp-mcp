package main

import (
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func albumAssoc(parent string) *waProto.MessageContextInfo {
	return &waProto.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType:  waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
		ParentMessageKey: &waProto.MessageKey{ID: proto.String(parent)},
	}}
}

// O álbum chega como AssociatedChildMessage com a foto dentro: era descartado (447 no log).
func TestAlbumChildDesembrulhaEAchaOAlbum(t *testing.T) {
	inner := &waProto.Message{
		ImageMessage:       &waProto.ImageMessage{Caption: proto.String("praia"), URL: proto.String("https://mmg/x")},
		MessageContextInfo: albumAssoc("ALB1"),
	}
	for name, msg := range map[string]*waProto.Message{
		"associacao dentro": {AssociatedChildMessage: &waProto.FutureProofMessage{Message: inner}},
		"associacao fora": {AssociatedChildMessage: &waProto.FutureProofMessage{Message: &waProto.Message{
			ImageMessage: inner.ImageMessage}}, MessageContextInfo: albumAssoc("ALB1")},
		"efemera": {EphemeralMessage: &waProto.FutureProofMessage{Message: &waProto.Message{
			AssociatedChildMessage: &waProto.FutureProofMessage{Message: inner}}}},
		"envio nosso (sem envelope)": inner,
	} {
		if mt, _, url, _, _, _, _ := extractMediaInfo(msg); mt != "image" || url != "https://mmg/x" {
			t.Errorf("%s: media = %q %q", name, mt, url)
		}
		if got := extractTextContent(msg); got != "praia" {
			t.Errorf("%s: texto = %q", name, got)
		}
		if got := albumID(msg); got != "ALB1" {
			t.Errorf("%s: albumID = %q", name, got)
		}
	}
	if got := albumID(&waProto.Message{Conversation: proto.String("oi")}); got != "" {
		t.Errorf("mensagem comum ganhou álbum %q", got)
	}
	if !silentDrop["AlbumMessage"] {
		t.Error("a casca do álbum (sem mídia) não pode virar warn de descarte")
	}
}

func TestSetAlbumGravaENaoApagaNaReentrega(t *testing.T) {
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	chat := "5527999999999@s.whatsapp.net"
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := store.StoreChat(chat, "Fulano", t0); err != nil {
		t.Fatal(err)
	}
	put := func() {
		if err := store.StoreMessage("a1", chat, "5527999999999", "", t0, false,
			"image", "x.jpg", "u", nil, nil, nil, 0, "", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	put()
	if err := store.SetAlbum("a1", chat, "ALB1"); err != nil {
		t.Fatal(err)
	}
	put()
	_ = store.SetAlbum("a1", chat, "")
	var got string
	if err := store.db.QueryRow(`SELECT IFNULL(album_id,'') FROM messages WHERE id='a1'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "ALB1" {
		t.Fatalf("album_id = %q, want ALB1", got)
	}
}

// Encaminhar = a mensagem nova leva IsForwarded e o score da original + 1, em qualquer tipo.
func TestMarkForwarded(t *testing.T) {
	txt := &waProto.Message{Conversation: proto.String("oi")}
	markForwarded(txt, 1)
	if txt.GetConversation() != "" || txt.GetExtendedTextMessage().GetText() != "oi" {
		t.Fatalf("texto puro não carrega ContextInfo: precisa virar ExtendedText (%v)", txt)
	}
	if got := forwardScore(txt); got != 1 {
		t.Fatalf("texto: score = %d", got)
	}
	img := &waProto.Message{ImageMessage: &waProto.ImageMessage{Caption: proto.String("c")}}
	markForwarded(img, 5)
	if got := forwardScore(img); got != 5 {
		t.Fatalf("imagem: score = %d", got)
	}
	for _, m := range []*waProto.Message{
		{AudioMessage: &waProto.AudioMessage{}}, {VideoMessage: &waProto.VideoMessage{}},
		{DocumentMessage: &waProto.DocumentMessage{}}, {StickerMessage: &waProto.StickerMessage{}},
	} {
		markForwarded(m, 2)
		if got := forwardScore(m); got != 2 {
			t.Errorf("%s: score = %d", messageTypeName(m), got)
		}
	}
}

// Filho de álbum que NÓS mandamos: aponta para a casca e é lido de volta pelo albumID.
func TestAlbumChildDoEnvio(t *testing.T) {
	m := &waProto.Message{ImageMessage: &waProto.ImageMessage{}}
	setAlbumParent(m, "5527999999999@s.whatsapp.net", "ALB9")
	if got := albumID(m); got != "ALB9" {
		t.Fatalf("albumID = %q", got)
	}
	if !m.GetMessageContextInfo().GetMessageAssociation().GetParentMessageKey().GetFromMe() {
		t.Fatal("a casca do álbum é nossa: FromMe tem de ir true")
	}
	if a := albumShell([]string{"a.jpg", "b.PNG", "c.mp4"}); a.GetExpectedImageCount() != 2 || a.GetExpectedVideoCount() != 1 {
		t.Fatalf("contagem da casca = %d fotos %d vídeos", a.GetExpectedImageCount(), a.GetExpectedVideoCount())
	}
	if albumMediaOK([]string{"a.jpg", "b.pdf"}) || albumMediaOK([]string{"a.jpg"}) || !albumMediaOK([]string{"a.jpg", "b.mov"}) {
		t.Fatal("álbum é 2+ fotos/vídeos; documento sai avulso")
	}
}
