package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"testing"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
)

type fakeProfile struct {
	calls    []string
	photo    []byte
	photoTo  types.JID
	failPriv bool
}

func (f *fakeProfile) TryFetchPrivacySettings(ctx context.Context, _ bool) (*types.PrivacySettings, error) {
	if f.failPriv {
		return nil, errors.New("boom")
	}
	return &types.PrivacySettings{LastSeen: "contacts", Online: "all", ReadReceipts: "none"}, nil
}
func (f *fakeProfile) SetPrivacySetting(ctx context.Context, n types.PrivacySettingType, v types.PrivacySetting) (types.PrivacySettings, error) {
	f.calls = append(f.calls, "priv:"+string(n)+"="+string(v))
	return types.PrivacySettings{}, nil
}
func (f *fakeProfile) SetStatusMessage(ctx context.Context, s types.SetStatusInput) error {
	f.calls = append(f.calls, "about:"+*s.Text)
	return nil
}
func (f *fakeProfile) SetGroupPhoto(ctx context.Context, jid types.JID, b []byte) (string, error) {
	f.calls = append(f.calls, "photo")
	f.photo, f.photoTo = b, jid
	return "1", nil
}
func (f *fakeProfile) GetUserInfo(ctx context.Context, jids []types.JID) (map[types.JID]types.UserInfo, error) {
	d := jids[0]
	d.Device = 3
	return map[types.JID]types.UserInfo{jids[0]: {Status: "Ocupado", PictureID: "99", Devices: []types.JID{jids[0], d}}}, nil
}
func (f *fakeProfile) GetStatusPrivacy(ctx context.Context) ([]types.StatusPrivacy, error) {
	return []types.StatusPrivacy{{Type: "contacts", IsDefault: true}}, nil
}
func (f *fakeProfile) SendAppState(ctx context.Context, p appstate.PatchInfo) error {
	f.calls = append(f.calls, "name")
	return nil
}

var selfJID = types.JID{User: "5527999990000", Server: types.DefaultUserServer, Device: 7}

func TestReadProfile(t *testing.T) {
	out := readProfile(context.Background(), &fakeProfile{}, selfJID, "Alan")
	if out["jid"] != "5527999990000@s.whatsapp.net" || out["name"] != "Alan" || out["about"] != "Ocupado" {
		t.Fatalf("perfil errado: %v", out)
	}
	if p := out["privacy"].(map[string]string); p["last"] != "contacts" || p["readreceipts"] != "none" {
		t.Fatalf("privacidade errada: %v", p)
	}
	if len(out["devices"].([]string)) != 2 || out["status_privacy"].(map[string]any)["type"] != "contacts" {
		t.Fatalf("aparelhos/status errados: %v", out)
	}
	// falha parcial não derruba o resto: vai em errors
	out = readProfile(context.Background(), &fakeProfile{failPriv: true}, selfJID, "Alan")
	if out["about"] != "Ocupado" || out["errors"].(map[string]string)["privacy"] == "" {
		t.Fatalf("falha parcial sumiu: %v", out)
	}
}

func TestApplyProfileRejectsBadPrivacyBeforeWriting(t *testing.T) {
	f := &fakeProfile{}
	about := "x"
	_, err := applyProfile(context.Background(), f, profileUpdate{About: &about, Privacy: map[string]string{"online": "none"}})
	if err == nil || len(f.calls) != 0 {
		t.Fatalf("valor inválido devia recusar sem escrever nada: err=%v calls=%v", err, f.calls)
	}
}

func TestApplyProfileWritesAll(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 900, 500))
	img.Set(450, 250, color.White)
	var pngBuf bytes.Buffer
	png.Encode(&pngBuf, img)
	b64 := base64.StdEncoding.EncodeToString(pngBuf.Bytes())
	name, about := "Alan B", "Em reunião"
	f := &fakeProfile{}
	done, err := applyProfile(context.Background(), f, profileUpdate{
		Name: &name, About: &about, PhotoB64: &b64, Privacy: map[string]string{"readreceipts": "all"}})
	if err != nil || len(done) != 4 {
		t.Fatalf("done=%v err=%v", done, err)
	}
	if !f.photoTo.IsEmpty() {
		t.Fatalf("foto própria vai sem alvo, foi para %s", f.photoTo)
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(f.photo))
	if err != nil || cfg.Width != 500 || cfg.Height != 500 {
		t.Fatalf("foto devia virar JPEG quadrado 500x500: %+v %v", cfg, err)
	}
	// "" tira a foto: chama com nil
	empty := ""
	f = &fakeProfile{}
	if _, err := applyProfile(context.Background(), f, profileUpdate{PhotoB64: &empty}); err != nil || f.photo != nil || len(f.calls) != 1 {
		t.Fatalf("tirar foto: %v %v", err, f.calls)
	}
}

func TestSquareJPEGCapsSide(t *testing.T) {
	var buf bytes.Buffer
	jpeg.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 2000, 1200)), nil)
	out, err := squareJPEG(buf.Bytes(), 640)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := jpeg.DecodeConfig(bytes.NewReader(out))
	if cfg.Width != 640 || cfg.Height != 640 {
		t.Fatalf("%dx%d", cfg.Width, cfg.Height)
	}
	if _, err := squareJPEG([]byte("não é imagem"), 640); err == nil {
		t.Fatal("lixo devia falhar")
	}
}
