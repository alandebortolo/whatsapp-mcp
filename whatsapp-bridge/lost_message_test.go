package main

import (
	"testing"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// 05/12/2026: mensagem do Kalleo chegou indisponível, o celular devolveu vazia e a ponte
// descartou; ninguém soube que ele tinha falado.
func TestLostMessageText(t *testing.T) {
	lost := &events.Message{Info: types.MessageInfo{ID: "3EB0CCCA2A8A98E3519556"}, UnavailableRequestID: "req"}
	if lostMessageText(lost) != LostMessageText {
		t.Fatal("mensagem devolvida vazia pelo celular tem de virar aviso")
	}
	mine := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{IsFromMe: true}}, UnavailableRequestID: "req"}
	normal := &events.Message{Info: types.MessageInfo{ID: "x"}}
	withText := &events.Message{Message: &waProto.Message{}, UnavailableRequestID: "req"}
	for _, m := range []*events.Message{nil, mine, normal, withText} {
		if lostMessageText(m) != "" {
			t.Fatalf("só a mensagem de terceiro devolvida sem conteúdo vira aviso: %+v", m)
		}
	}
}
