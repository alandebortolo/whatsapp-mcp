package main

import (
	"bytes"
	"fmt"
	"image"
	_ "image/gif" // decoders registrados para image.Decode
	"image/jpeg"
	_ "image/png"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// groupPhotoSide: o WhatsApp guarda a foto de grupo quadrada; 640 px é o que o app manda.
const groupPhotoSide = 640

// groupPhotoJPEG deixa qualquer foto (JPEG/PNG/GIF) do jeito que o WhatsApp aceita: quadrado
// do centro, até 640 px, JPEG. Antes só o `cld` convertia (sips, só macOS); o app do celular
// e a engine no Windows mandam a foto crua, e PNG ou retângulo voltava recusado.
func groupPhotoJPEG(data []byte) ([]byte, error) {
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("não é imagem JPEG/PNG/GIF: %w", err)
	}
	b := src.Bounds()
	side := b.Dx()
	if b.Dy() < side {
		side = b.Dy()
	}
	if side == 0 {
		return nil, fmt.Errorf("imagem vazia")
	}
	x0, y0 := b.Min.X+(b.Dx()-side)/2, b.Min.Y+(b.Dy()-side)/2
	out := side
	if out > groupPhotoSide {
		out = groupPhotoSide
	}
	dst := image.NewRGBA(image.Rect(0, 0, out, out))
	// média da área (box filter): reduzir pegando um pixel só serrilha a foto
	for y := 0; y < out; y++ {
		sy0, sy1 := y0+y*side/out, y0+(y+1)*side/out
		for x := 0; x < out; x++ {
			sx0, sx1 := x0+x*side/out, x0+(x+1)*side/out
			var r, g, bl, a, n uint64
			for sy := sy0; sy < sy1; sy++ {
				for sx := sx0; sx < sx1; sx++ {
					cr, cg, cb, ca := src.At(sx, sy).RGBA()
					r, g, bl, a, n = r+uint64(cr), g+uint64(cg), bl+uint64(cb), a+uint64(ca), n+1
				}
			}
			i := dst.PixOffset(x, y)
			dst.Pix[i], dst.Pix[i+1], dst.Pix[i+2], dst.Pix[i+3] =
				uint8(r/n>>8), uint8(g/n>>8), uint8(bl/n>>8), uint8(a/n>>8)
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 85}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// isMeParticipant diz se o participante é ESTE número. O grupo pode endereçar por número
// OU por LID: comparar só um dos dois erra (mesma regra do /api/groups).
func isMeParticipant(me types.JID, myLID types.JID, p types.GroupParticipant) bool {
	return (me.User != "" && (p.JID.User == me.User || p.PhoneNumber.User == me.User)) ||
		(myLID.User != "" && p.LID.User == myLID.User)
}

// myIDs devolve número e LID deste aparelho (vazios antes do pareamento).
func myIDs(client *whatsmeow.Client) (types.JID, types.JID) {
	var me types.JID
	if client.Store.ID != nil {
		me = client.Store.ID.ToNonAD()
	}
	return me, client.Store.LID
}
