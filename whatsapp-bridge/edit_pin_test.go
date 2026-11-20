package main

import (
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func editPinStore(t *testing.T) (*MessageStore, string, time.Time) {
	t.Helper()
	store, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	chat := "5527999999999@s.whatsapp.net"
	t0 := time.Date(2026, 11, 20, 14, 0, 0, 0, time.UTC)
	if err := store.StoreChat(chat, "Fulano", t0); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("m1", chat, "5527999999999", "texto com erro", t0, false,
		"", "", "", nil, nil, nil, 0, "", "", ""); err != nil {
		t.Fatal(err)
	}
	return store, chat, t0
}

// Edição recebida (já desembrulhada do EditedMessage pelo whatsmeow) troca o content da
// alvo e grava edited_at; edição mais velha que chega depois não desfaz a nova.
func TestApplyEdit(t *testing.T) {
	store, chat, t0 := editPinStore(t)
	edit := func(id, text string, ts time.Time) *events.Message {
		return &events.Message{
			Info: types.MessageInfo{ID: "e-" + text, Timestamp: ts}, IsEdit: true,
			Message: &waProto.Message{ProtocolMessage: &waProto.ProtocolMessage{
				Type:          waProto.ProtocolMessage_MESSAGE_EDIT.Enum(),
				Key:           &waCommon.MessageKey{ID: proto.String(id), RemoteJID: proto.String(chat)},
				EditedMessage: &waProto.Message{Conversation: proto.String(text)},
			}},
		}
	}
	plain := &events.Message{Info: types.MessageInfo{ID: "m2"},
		Message: &waProto.Message{Conversation: proto.String("oi")}}
	if applyEdit(store, chat, plain, waLog.Noop) {
		t.Fatal("mensagem comum tratada como edição")
	}
	t2 := t0.Add(2 * time.Minute)
	if !applyEdit(store, chat, edit("m1", "texto certo", t2), waLog.Noop) {
		t.Fatal("MESSAGE_EDIT não reconhecido")
	}
	if !applyEdit(store, chat, edit("m1", "versão velha", t0.Add(time.Minute)), waLog.Noop) {
		t.Fatal("MESSAGE_EDIT não reconhecido")
	}
	var content string
	var editedAt time.Time
	if err := store.db.QueryRow("SELECT content, edited_at FROM messages WHERE id='m1'").Scan(&content, &editedAt); err != nil {
		t.Fatal(err)
	}
	if content != "texto certo" || !editedAt.Equal(t2) {
		t.Fatalf("content=%q edited_at=%v", content, editedAt)
	}
	// alvo fora do store: reconhece e não quebra
	if !applyEdit(store, chat, edit("nao-existe", "x", t2), waLog.Noop) {
		t.Fatal("edição de alvo ausente deveria ser consumida")
	}
}

// Fixar recebido grava pinned_at/pin_expires (duração do MessageContextInfo, padrão 7 dias);
// desafixar limpa os dois.
func TestApplyPin(t *testing.T) {
	store, chat, t0 := editPinStore(t)
	pin := func(kind waProto.PinInChatMessage_Type, secs uint32, ts time.Time) *events.Message {
		m := &waProto.Message{PinInChatMessage: &waProto.PinInChatMessage{
			Type: kind.Enum(),
			Key:  &waCommon.MessageKey{ID: proto.String("m1"), RemoteJID: proto.String(chat)},
		}}
		if secs > 0 {
			m.MessageContextInfo = &waProto.MessageContextInfo{MessageAddOnDurationInSecs: proto.Uint32(secs)}
		}
		return &events.Message{Info: types.MessageInfo{ID: "p", Timestamp: ts}, Message: m}
	}
	plain := &events.Message{Info: types.MessageInfo{ID: "m2"},
		Message: &waProto.Message{Conversation: proto.String("oi")}}
	if applyPin(store, chat, plain, waLog.Noop) {
		t.Fatal("mensagem comum tratada como fixar")
	}
	t1 := t0.Add(time.Minute)
	if !applyPin(store, chat, pin(waProto.PinInChatMessage_PIN_FOR_ALL, 86400, t1), waLog.Noop) {
		t.Fatal("PIN_FOR_ALL não reconhecido")
	}
	var pinnedAt, expires time.Time
	if err := store.db.QueryRow("SELECT pinned_at, pin_expires FROM messages WHERE id='m1'").Scan(&pinnedAt, &expires); err != nil {
		t.Fatal(err)
	}
	if !pinnedAt.Equal(t1) || !expires.Equal(t1.Add(24*time.Hour)) {
		t.Fatalf("pinned_at=%v pin_expires=%v", pinnedAt, expires)
	}
	if !applyPin(store, chat, pin(waProto.PinInChatMessage_PIN_FOR_ALL, 0, t1), waLog.Noop) {
		t.Fatal("PIN sem duração não reconhecido")
	}
	_ = store.db.QueryRow("SELECT pin_expires FROM messages WHERE id='m1'").Scan(&expires)
	if !expires.Equal(t1.Add(7 * 24 * time.Hour)) {
		t.Fatalf("padrão de 7 dias: pin_expires=%v", expires)
	}
	if !applyPin(store, chat, pin(waProto.PinInChatMessage_UNPIN_FOR_ALL, 0, t1.Add(time.Minute)), waLog.Noop) {
		t.Fatal("UNPIN não reconhecido")
	}
	var n int
	_ = store.db.QueryRow("SELECT COUNT(*) FROM messages WHERE id='m1' AND pinned_at IS NULL AND pin_expires IS NULL").Scan(&n)
	if n != 1 {
		t.Fatal("desafixar não limpou")
	}
}
