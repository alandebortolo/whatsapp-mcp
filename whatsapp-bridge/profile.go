package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	_ "image/png"
	"net/http"
	"slices"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
)

// profileClient: o pedaço do whatsmeow que o perfil usa (o *whatsmeow.Client cumpre;
// o teste usa um falso).
type profileClient interface {
	TryFetchPrivacySettings(ctx context.Context, ignoreCache bool) (*types.PrivacySettings, error)
	SetPrivacySetting(ctx context.Context, name types.PrivacySettingType, value types.PrivacySetting) (types.PrivacySettings, error)
	SetStatusMessage(ctx context.Context, status types.SetStatusInput) error
	SetGroupPhoto(ctx context.Context, jid types.JID, avatar []byte) (string, error)
	GetUserInfo(ctx context.Context, jids []types.JID) (map[types.JID]types.UserInfo, error)
	GetStatusPrivacy(ctx context.Context) ([]types.StatusPrivacy, error)
	SendAppState(ctx context.Context, patch appstate.PatchInfo) error
}

// privacyValues: os valores que o WhatsApp aceita em cada item (os mesmos do app dele).
var privacyValues = map[types.PrivacySettingType][]types.PrivacySetting{
	types.PrivacySettingTypeLastSeen:     {"all", "contacts", "contact_blacklist", "none"},
	types.PrivacySettingTypeOnline:       {"all", "match_last_seen"},
	types.PrivacySettingTypeProfile:      {"all", "contacts", "contact_blacklist", "none"},
	types.PrivacySettingTypeStatus:       {"all", "contacts", "contact_blacklist", "none"},
	types.PrivacySettingTypeReadReceipts: {"all", "none"},
	types.PrivacySettingTypeGroupAdd:     {"all", "contacts", "contact_blacklist", "none"},
	types.PrivacySettingTypeCallAdd:      {"all", "known"},
}

func privacyMap(p types.PrivacySettings) map[string]string {
	return map[string]string{
		"last": string(p.LastSeen), "online": string(p.Online), "profile": string(p.Profile),
		"status": string(p.Status), "readreceipts": string(p.ReadReceipts),
		"groupadd": string(p.GroupAdd), "calladd": string(p.CallAdd),
	}
}

func validPrivacy(name, value string) bool {
	for _, v := range privacyValues[types.PrivacySettingType(name)] {
		if string(v) == value {
			return true
		}
	}
	return false
}

// readProfile lê do servidor do WhatsApp: recado e foto (usync do próprio número),
// aparelhos vinculados, privacidade e quem vê o status. Falha de um item vai no
// "errors" em vez de derrubar o resto.
func readProfile(ctx context.Context, c profileClient, self types.JID, pushName string) map[string]any {
	out := map[string]any{"success": true, "jid": self.ToNonAD().String(), "name": pushName}
	errs := map[string]string{}
	if info, err := c.GetUserInfo(ctx, []types.JID{self.ToNonAD()}); err != nil {
		errs["info"] = err.Error()
	} else if u, ok := info[self.ToNonAD()]; ok {
		out["about"] = u.Status
		out["picture_id"] = u.PictureID
		devs := []string{}
		for _, d := range u.Devices {
			devs = append(devs, d.String())
		}
		out["devices"] = devs
	}
	if p, err := c.TryFetchPrivacySettings(ctx, true); err != nil {
		errs["privacy"] = err.Error()
	} else {
		out["privacy"] = privacyMap(*p)
	}
	if sp, err := c.GetStatusPrivacy(ctx); err != nil {
		errs["status_privacy"] = err.Error()
	} else {
		for _, s := range sp {
			if s.IsDefault {
				out["status_privacy"] = map[string]any{"type": string(s.Type), "count": len(s.List)}
			}
		}
	}
	if len(errs) > 0 {
		out["errors"] = errs
	}
	return out
}

type profileUpdate struct {
	Name     *string           `json:"name"`
	About    *string           `json:"about"`
	PhotoB64 *string           `json:"photo_b64"` // "" tira a foto
	Privacy  map[string]string `json:"privacy"`
}

// applyProfile grava o que veio, na ordem; devolve o que já foi feito até o erro
// (o chamador mostra o parcial em vez de fingir que nada mudou).
func applyProfile(ctx context.Context, c profileClient, req profileUpdate) ([]string, error) {
	done := []string{}
	for k, v := range req.Privacy { // valida tudo antes de escrever qualquer coisa
		if !validPrivacy(k, v) {
			return done, fmt.Errorf("privacidade %q não aceita %q", k, v)
		}
	}
	var photo []byte
	if req.PhotoB64 != nil && *req.PhotoB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(*req.PhotoB64)
		if err != nil {
			return done, fmt.Errorf("foto: base64 inválido")
		}
		if photo, err = squareJPEG(raw, 640); err != nil {
			return done, fmt.Errorf("foto: %w", err)
		}
	}
	if req.Name != nil {
		if *req.Name == "" {
			return done, fmt.Errorf("nome vazio")
		}
		if err := c.SendAppState(ctx, appstate.BuildSettingPushName(*req.Name)); err != nil {
			return done, fmt.Errorf("nome: %w", err)
		}
		done = append(done, "name")
	}
	if req.About != nil {
		if err := c.SetStatusMessage(ctx, types.SetStatusInput{Text: req.About}); err != nil {
			return done, fmt.Errorf("recado: %w", err)
		}
		done = append(done, "about")
	}
	if req.PhotoB64 != nil {
		// alvo vazio = a própria foto (com alvo seria a de um grupo)
		if _, err := c.SetGroupPhoto(ctx, types.EmptyJID, photo); err != nil {
			return done, fmt.Errorf("foto: %w", err)
		}
		done = append(done, "photo")
	}
	for k, v := range req.Privacy {
		if _, err := c.SetPrivacySetting(ctx, types.PrivacySettingType(k), types.PrivacySetting(v)); err != nil {
			return done, fmt.Errorf("privacidade %s: %w", k, err)
		}
		done = append(done, "privacy."+k)
	}
	return done, nil
}

// squareJPEG: recorte central quadrado, lado <= side, JPEG — o formato que o WhatsApp
// aceita na foto de perfil (outro formato volta ErrInvalidImageFormat).
func squareJPEG(raw []byte, side int) ([]byte, error) {
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("imagem ilegível (use JPEG ou PNG)")
	}
	b := src.Bounds()
	n := min(b.Dx(), b.Dy())
	x0, y0 := b.Min.X+(b.Dx()-n)/2, b.Min.Y+(b.Dy()-n)/2
	out := min(n, side)
	scale := float64(n) / float64(out)
	dst := image.NewRGBA(image.Rect(0, 0, out, out))
	for y := 0; y < out; y++ { // vizinho mais próximo, como o fetchThumb
		for x := 0; x < out; x++ {
			dst.Set(x, y, src.At(x0+int(float64(x)*scale), y0+int(float64(y)*scale)))
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 85}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// registerProfileRoutes: GET/POST /api/profile — perfil e privacidade do próprio número.
func registerProfileRoutes(mux *http.ServeMux, client *whatsmeow.Client) {
	mux.HandleFunc("/api/profile", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if client == nil || !client.IsConnected() || client.Store.ID == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		switch r.Method {
		case http.MethodGet:
			json.NewEncoder(w).Encode(readProfile(ctx, client, *client.Store.ID, client.Store.PushName))
		case http.MethodPost:
			var req profileUpdate
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid request format", http.StatusBadRequest)
				return
			}
			done, err := applyProfile(ctx, client, req)
			if slices.Contains(done, "name") {
				client.Store.PushName = *req.Name
			}
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				json.NewEncoder(w).Encode(map[string]any{"success": false, "message": err.Error(), "done": done})
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"success": true, "message": "ok", "done": done})
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})
}
