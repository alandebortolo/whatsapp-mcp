package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A linked device can change the blocklist independently. Every GET reads the
// authoritative list; the revision also makes incoming changes observable.
var blocklistRevision atomic.Uint64

func handleBlocklistEvent(evt interface{}) bool {
	change, ok := evt.(*events.Blocklist)
	if !ok {
		return false
	}
	revision := blocklistRevision.Add(1)
	log.Printf("blocklist changed: action=%q changes=%d revision=%d", change.Action, len(change.Changes), revision)
	return true
}

type blocklistClient interface {
	IsConnected() bool
	GetBlocklist(context.Context, string) (*types.Blocklist, error)
	UpdateBlocklist(context.Context, types.JID, events.BlocklistChangeAction, string) (*types.Blocklist, error)
}

func blocklistPerson(raw string) (types.JID, error) {
	jid, err := types.ParseJID(raw)
	if err != nil || jid.User == "" || jid.Device != 0 || jid.String() != raw || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return types.EmptyJID, fmt.Errorf("jid deve identificar uma pessoa do WhatsApp")
	}
	for _, digit := range jid.User {
		if digit < '0' || digit > '9' {
			return types.EmptyJID, fmt.Errorf("jid deve identificar uma pessoa do WhatsApp")
		}
	}
	return jid, nil
}

func registerBlocklistRoutes(mux *http.ServeMux, client blocklistClient) {
	mux.HandleFunc("/api/blocklist", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fail := func(status int, message string) {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": message})
		}
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.Header().Set("Allow", "GET, POST")
			fail(http.StatusMethodNotAllowed, "use GET ou POST")
			return
		}
		if !client.IsConnected() {
			fail(http.StatusServiceUnavailable, "WhatsApp desconectado")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
		defer cancel()
		var list *types.Blocklist
		var err error
		if r.Method == http.MethodGet {
			list, err = client.GetBlocklist(ctx, "")
		} else {
			var req struct {
				JID    string                       `json:"jid"`
				Action events.BlocklistChangeAction `json:"action"`
			}
			decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
			decoder.DisallowUnknownFields()
			if err = decoder.Decode(&req); err != nil {
				fail(http.StatusBadRequest, "JSON inválido")
				return
			}
			if err = decoder.Decode(new(any)); err != io.EOF {
				fail(http.StatusBadRequest, "JSON inválido")
				return
			}
			jid, parseErr := blocklistPerson(strings.TrimSpace(req.JID))
			if parseErr != nil {
				fail(http.StatusBadRequest, parseErr.Error())
				return
			}
			if req.Action != events.BlocklistChangeActionBlock && req.Action != events.BlocklistChangeActionUnblock {
				fail(http.StatusBadRequest, "action deve ser block ou unblock")
				return
			}
			list, err = client.UpdateBlocklist(ctx, jid, req.Action, "")
		}
		if err != nil {
			log.Printf("blocklist %s failed: %v", r.Method, err)
			fail(http.StatusBadGateway, fmt.Sprintf("Não foi possível consultar ou atualizar os bloqueados: %v", err))
			return
		}
		if list == nil {
			log.Printf("blocklist %s returned no list", r.Method)
			fail(http.StatusBadGateway, "WhatsApp não devolveu a lista de bloqueados")
			return
		}
		jids, aliases := []string{}, []string{}
		seen, aliasSeen := map[string]bool{}, map[string]bool{}
		for _, item := range list.Items {
			jid := item.PN
			if jid.IsEmpty() {
				jid = item.LID
			}
			if !jid.IsEmpty() && !seen[jid.String()] {
				jids = append(jids, jid.ToNonAD().String())
				seen[jid.String()] = true
			}
			for _, alias := range []types.JID{item.PN, item.LID} {
				if !alias.IsEmpty() && !aliasSeen[alias.String()] {
					aliases = append(aliases, alias.ToNonAD().String())
					aliasSeen[alias.String()] = true
				}
			}
		}
		sort.Strings(jids)
		sort.Strings(aliases)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "jids": jids, "aliases": aliases, "revision": blocklistRevision.Load()})
	})
}
