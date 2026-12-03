package main

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestGroupPhotoJPEGCropsCenterSquareAndShrinks(t *testing.T) {
	// 1600x900 PNG: metade esquerda vermelha, direita azul; o centro quadrado pega as duas
	src := image.NewRGBA(image.Rect(0, 0, 1600, 900))
	for y := 0; y < 900; y++ {
		for x := 0; x < 1600; x++ {
			c := color.RGBA{255, 0, 0, 255}
			if x >= 800 {
				c = color.RGBA{0, 0, 255, 255}
			}
			src.Set(x, y, c)
		}
	}
	var in bytes.Buffer
	if err := png.Encode(&in, src); err != nil {
		t.Fatal(err)
	}
	out, err := groupPhotoJPEG(in.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	img, err := jpeg.Decode(bytes.NewReader(out))
	if err != nil {
		t.Fatalf("saída não é JPEG: %v", err)
	}
	if b := img.Bounds(); b.Dx() != 640 || b.Dy() != 640 {
		t.Fatalf("esperava 640x640, veio %v", b)
	}
	if r, _, bl, _ := img.At(10, 320).RGBA(); r>>8 < 200 || bl>>8 > 60 {
		t.Fatalf("lado esquerdo devia ser vermelho: r=%d b=%d", r>>8, bl>>8)
	}
	if r, _, bl, _ := img.At(630, 320).RGBA(); bl>>8 < 200 || r>>8 > 60 {
		t.Fatalf("lado direito devia ser azul: r=%d b=%d", r>>8, bl>>8)
	}
}

func TestGroupPhotoJPEGKeepsSmallAndRejectsJunk(t *testing.T) {
	var in bytes.Buffer
	_ = jpeg.Encode(&in, image.NewRGBA(image.Rect(0, 0, 300, 200)), nil)
	out, err := groupPhotoJPEG(in.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	img, _ := jpeg.Decode(bytes.NewReader(out))
	if b := img.Bounds(); b.Dx() != 200 || b.Dy() != 200 {
		t.Fatalf("pequena não amplia, só recorta: veio %v", b)
	}
	if _, err := groupPhotoJPEG([]byte("not an image")); err == nil {
		t.Fatal("lixo devia dar erro")
	}
}

func TestIsMeParticipantByPhoneOrLID(t *testing.T) {
	me := types.NewJID("5527999990000", types.DefaultUserServer)
	lid := types.NewJID("123456", types.HiddenUserServer)
	byLID := types.GroupParticipant{JID: types.NewJID("123456", types.HiddenUserServer), LID: lid}
	byPN := types.GroupParticipant{JID: me}
	other := types.GroupParticipant{JID: types.NewJID("5511888880000", types.DefaultUserServer)}
	if !isMeParticipant(me, lid, byLID) || !isMeParticipant(me, lid, byPN) {
		t.Fatal("devia reconhecer por LID e por número")
	}
	if isMeParticipant(me, lid, other) || isMeParticipant(types.JID{}, types.JID{}, byPN) {
		t.Fatal("não devia reconhecer outro número nem aparelho sem pareamento")
	}
}
