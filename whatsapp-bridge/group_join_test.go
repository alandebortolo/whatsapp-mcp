package main

import (
	"context"
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

type fakeJoiner struct {
	link string
	inv  groupInvite
}

func (f *fakeJoiner) JoinGroupWithLink(_ context.Context, code string) (types.JID, error) {
	f.link = code
	return types.NewJID("1", types.GroupServer), nil
}

func (f *fakeJoiner) JoinGroupWithInvite(_ context.Context, jid, inviter types.JID, code string, exp int64) error {
	f.inv = groupInvite{jid, inviter, code, exp}
	return nil
}

func TestJoinGroup(t *testing.T) {
	s, err := NewMessageStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, f := context.Background(), &fakeJoiner{}
	if _, err := joinGroup(ctx, f, s, "https://chat.whatsapp.com/Abc?mode=x", "", nil, 0); err != nil || f.link != "Abc" {
		t.Fatalf("link: %q %v", f.link, err)
	}
	if _, err := joinGroup(ctx, f, s, "https://exemplo.com/Abc", "", nil, 0); err == nil {
		t.Fatal("link de fora do WhatsApp deveria ser recusado")
	}

	inviter := types.NewJID("97", types.HiddenUserServer)
	msg := &waProto.Message{GroupInviteMessage: &waProto.GroupInviteMessage{
		GroupJID: proto.String("120363@g.us"), InviteCode: proto.String("Cod"), InviteExpiration: proto.Int64(99)}}
	calls := 0
	refetch := func() error { calls++; return s.storeGroupInvite("M1", inviter, false, msg) }
	for i := 0; i < 2; i++ { // a segunda usa o que ficou guardado
		jid, err := joinGroup(ctx, f, s, "", "M1", refetch, time.Second)
		if err != nil || jid.String() != "120363@g.us" {
			t.Fatalf("convite: %v %v", jid, err)
		}
	}
	if want := (groupInvite{types.NewJID("120363", types.GroupServer), inviter, "Cod", 99}); f.inv != want || calls != 1 {
		t.Fatalf("got %+v calls=%d", f.inv, calls)
	}
	if _, err := joinGroup(ctx, f, s, "", "SUMIU", func() error { return nil }, 0); err == nil {
		t.Fatal("convite que o celular não devolve deveria dar erro")
	}
}
