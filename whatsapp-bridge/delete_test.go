package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestDeleteMessageAndChatFromStore(t *testing.T) {
	s := testStore(t)
	chat := "5511999999999@s.whatsapp.net"
	now := time.Now()
	s.StoreChat(chat, "x", now)
	s.StoreChat("outro@s.whatsapp.net", "y", now)
	for i, id := range []string{"A", "B"} {
		if err := s.StoreMessage(id, chat, "5511999999999", "oi", now.Add(time.Duration(i)*time.Second), false, "", "", "", nil, nil, nil, 0, "", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	s.StoreMessage("C", "outro@s.whatsapp.net", "x", "oi", now, false, "", "", "", nil, nil, nil, 0, "", "", "")

	if id, _, _, _, ok := s.lastMessage(chat); !ok || id != "B" {
		t.Fatalf("lastMessage = %q %v, quer B", id, ok)
	}
	if n, _ := s.DeleteMessage("A", chat); n != 1 {
		t.Fatalf("DeleteMessage apagou %d", n)
	}
	if _, _, ok := s.GetMessageMeta("A", chat); ok {
		t.Fatal("A continua no store")
	}
	// o apagar que vem do celular passa pelo mesmo caminho
	applyDeleteEvent(s, &events.DeleteChat{JID: types.NewJID("5511999999999", types.DefaultUserServer)})
	if _, _, ok := s.GetMessageMeta("B", chat); ok {
		t.Fatal("conversa apagada mas B continua")
	}
	if _, _, ok := s.GetMessageMeta("C", "outro@s.whatsapp.net"); !ok {
		t.Fatal("apagou mensagem de OUTRA conversa")
	}
	var chats int
	s.db.QueryRow(`SELECT COUNT(*) FROM chats WHERE jid = ?`, chat).Scan(&chats)
	if chats != 0 {
		t.Fatal("linha da conversa ficou na lista")
	}
}

func TestBuildDeleteForMeIndex(t *testing.T) {
	group := types.NewJID("123", types.GroupServer)
	who := types.NewJID("5511", types.DefaultUserServer)
	p := buildDeleteForMe(group, who, "MID", false, time.Unix(1700000000, 0))
	idx := p.Mutations[0].Index
	want := []string{appstate.IndexDeleteMessageForMe, "123@g.us", "MID", "0", "5511@s.whatsapp.net"}
	for i := range want {
		if idx[i] != want[i] {
			t.Fatalf("índice %v, quer %v", idx, want)
		}
	}
	if p.Mutations[0].Value.GetDeleteMessageForMeAction().GetMessageTimestamp() != 1700000000 {
		t.Fatal("timestamp da mensagem errado")
	}
	// conversa individual / mensagem nossa: participante "0"
	if got := buildDeleteForMe(who, types.EmptyJID, "M", true, time.Now()).Mutations[0].Index; got[3] != "1" || got[4] != "0" {
		t.Fatalf("1:1 nossa: %v", got)
	}
}
