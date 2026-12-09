// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	lpcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"gopkg.in/yaml.v3"
)

const (
	maxWatch          = 5
	maxWatchAll       = 500
	maxFrontersLen    = 120
	maxNameLen        = 64
	maxBody           = 16 << 10
	registrationTTL   = 45 * 24 * time.Hour
	frontFreshTTL     = 12 * time.Hour
	frontCacheTTL     = 30 * 24 * time.Hour
	minFanoutInterval = 10 * time.Second
	tsSkew            = 10 * time.Minute
)

type gwConfig struct {
	ListenHost  string `yaml:"listen_host"`
	ListenPort  int    `yaml:"listen_port"`
	APIToken    string `yaml:"api_token"`
	APNsKeyPath string `yaml:"apns_key_path"`
	APNsKeyID   string `yaml:"apns_key_id"`
	AppleTeamID string `yaml:"apple_team_id"`
	BundleID    string `yaml:"bundle_id"`
	Production  bool   `yaml:"production"`
	DataPath    string `yaml:"data_path"`
}

func defaultConfig() *gwConfig {
	return &gwConfig{
		ListenHost:  "0.0.0.0",
		ListenPort:  7524,
		APIToken:    "",
		APNsKeyPath: "./AuthKey.p8",
		APNsKeyID:   "",
		AppleTeamID: "",
		BundleID:    "com.pluralstar.app",
		Production:  true,
		DataPath:    "./gateway-data.json",
	}
}

type registration struct {
	Env           string   `json:"env"`
	ActivityToken string   `json:"activity_token"`
	DeviceToken   string   `json:"device_token"`
	Watch         []string `json:"watch"`
	Pinned        []string `json:"pinned"`
	UpdatedAt     int64    `json:"updated_at"`
	System        string   `json:"system,omitempty"`
	Lines         string   `json:"lines,omitempty"`
}

type frontVariant struct {
	Fronters    string   `json:"fronters"`
	Primary     string   `json:"primary,omitempty"`
	CoFront     string   `json:"co_front,omitempty"`
	CoConscious string   `json:"co_conscious,omitempty"`
	StartTime   int64    `json:"start_time,omitempty"`
	Readers     []string `json:"readers,omitempty"`
}

type frontCacheEntry struct {
	Fronters  string `json:"fronters"`
	StartTime int64  `json:"start_time"`
	Name      string `json:"name"`
	At        int64  `json:"at"`

	AuthoredAt int64 `json:"authored_at,omitempty"`

	Primary     string `json:"primary,omitempty"`
	CoFront     string `json:"co_front,omitempty"`
	CoConscious string `json:"co_conscious,omitempty"`

	Readers []string `json:"readers,omitempty"`

	Scoped   bool           `json:"scoped,omitempty"`
	Variants []frontVariant `json:"variants,omitempty"`
	Hidden   []string       `json:"hidden,omitempty"`
}

func (e frontCacheEntry) shared() frontVariant {
	return frontVariant{Fronters: e.Fronters, Primary: e.Primary, CoFront: e.CoFront, CoConscious: e.CoConscious, StartTime: e.StartTime}
}

func (e frontCacheEntry) viewForReader(reader string) (frontVariant, bool) {
	if !e.Scoped {
		if !contains(e.Readers, reader) {
			return frontVariant{}, false
		}
		return e.shared(), true
	}
	for _, v := range e.Variants {
		if contains(v.Readers, reader) {
			return v, true
		}
	}
	return frontVariant{}, false
}

func (e frontCacheEntry) viewFor(pid string, reg registration) (frontVariant, bool) {
	if reg.System != "" {
		if !e.Scoped && len(e.Readers) == 0 {
			return e.shared(), true
		}
		return e.viewForReader(reg.System)
	}
	if !e.Scoped {
		return e.shared(), true
	}
	if v, ok := e.viewForReader(pid); ok {
		return v, true
	}
	if contains(e.Hidden, pid) {
		return frontVariant{}, false
	}
	return e.shared(), true
}

type store struct {
	mu     sync.Mutex
	fileMu sync.Mutex
	path   string

	Regs   map[string]registration    `json:"regs"`
	Fronts map[string]frontCacheEntry `json:"fronts"`
	Sent   map[string]string          `json:"sent"`

	lastFanout map[string]time.Time
	pending    map[string]bool
}

func sentKey(pid, sender string) string {
	return pid + "|" + sender
}

func newStore(path string) *store {
	s := &store{
		path:       path,
		Regs:       map[string]registration{},
		Fronts:     map[string]frontCacheEntry{},
		Sent:       map[string]string{},
		lastFanout: map[string]time.Time{},
		pending:    map[string]bool{},
	}
	raw, err := os.ReadFile(path)
	if err == nil {
		var onDisk struct {
			Regs   map[string]registration    `json:"regs"`
			Fronts map[string]frontCacheEntry `json:"fronts"`
			Sent   map[string]string          `json:"sent"`
		}
		if json.Unmarshal(raw, &onDisk) == nil {
			now := time.Now()
			for id, r := range onDisk.Regs {
				if now.Sub(time.UnixMilli(r.UpdatedAt)) < registrationTTL {
					s.Regs[id] = r
				}
			}
			for id, f := range onDisk.Fronts {
				if now.Sub(time.UnixMilli(f.At)) < frontCacheTTL {
					s.Fronts[id] = f
				}
			}
			for key, body := range onDisk.Sent {
				pid, sender, ok := strings.Cut(key, "|")
				if reg, live := s.Regs[pid]; ok && live && contains(reg.Watch, sender) {
					s.Sent[key] = body
				}
			}
		}
	}
	return s
}

func (s *store) persist() {
	s.mu.Lock()
	blob, err := json.Marshal(struct {
		Regs   map[string]registration    `json:"regs"`
		Fronts map[string]frontCacheEntry `json:"fronts"`
		Sent   map[string]string          `json:"sent"`
	}{s.Regs, s.Fronts, s.Sent})
	s.mu.Unlock()
	if err != nil {
		return
	}
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, blob, 0o600); err != nil {
		log.Printf("gateway: persist write: %v", err)
		return
	}
	var renameErr error
	for i := 0; i < 10; i++ {
		renameErr = os.Rename(tmp, s.path)
		if renameErr == nil {
			return
		}
		time.Sleep(time.Duration(50*(i+1)) * time.Millisecond)
	}
	log.Printf("gateway: persist rename (after retries): %v", renameErr)
}

func (s *store) dropSent(pid string, keep []string) {
	for key := range s.Sent {
		owner, sender, _ := strings.Cut(key, "|")
		if owner == pid && !contains(keep, sender) {
			delete(s.Sent, key)
		}
	}
}

type pushTarget struct {
	peer       string
	token      string
	production bool
	kind       string
	lines      string
	title      string
	body       string
}

func (s *store) friendLines(pid string, reg registration, lineSrc []string, now time.Time) string {
	src := append([]string(nil), lineSrc...)
	sort.Strings(src)
	var lines []string
	for _, watched := range src {
		f, ok := s.Fronts[watched]
		if !ok || now.Sub(time.UnixMilli(f.At)) > frontFreshTTL {
			continue
		}
		v, ok := f.viewFor(pid, reg)
		if !ok || v.Fronters == "" {
			continue
		}
		lines = append(lines, v.Fronters)
	}
	return strings.Join(lines, "\n")
}

func (s *store) targets(sender string, entry frontCacheEntry, prodConfig bool) []pushTarget {
	var out []pushTarget
	now := time.Now()
	for pid, reg := range s.Regs {
		production := reg.Env == "prod" && prodConfig
		lineSrc := reg.Pinned
		if len(lineSrc) == 0 {
			lineSrc = reg.Watch
		}
		if reg.ActivityToken != "" && contains(lineSrc, sender) {
			lines := s.friendLines(pid, reg, lineSrc, now)
			if lines != "" && lines != reg.Lines {
				reg.Lines = lines
				s.Regs[pid] = reg
				out = append(out, pushTarget{peer: pid, token: reg.ActivityToken, production: production, kind: "activity", lines: lines})
			}
		}
		self := reg.System
		if self == "" {
			self = pid
		}
		if reg.DeviceToken == "" || self == sender || !contains(reg.Watch, sender) {
			continue
		}
		body := ""
		if v, ok := entry.viewFor(pid, reg); ok {
			body = v.Fronters
		}
		key := sentKey(pid, sender)
		if body == s.Sent[key] {
			continue
		}
		if body == "" {
			delete(s.Sent, key)
			continue
		}
		s.Sent[key] = body
		out = append(out, pushTarget{peer: pid, token: reg.DeviceToken, production: production, kind: "alert", title: entry.Name, body: body})
	}
	return out
}

func verifySigned(peerID, edPubB64, sigB64, signed string) bool {
	pub, err := base64.StdEncoding.DecodeString(edPubB64)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return false
	}
	lp, err := lpcrypto.UnmarshalEd25519PublicKey(pub)
	if err != nil {
		return false
	}
	derived, err := peer.IDFromPublicKey(lp)
	if err != nil || derived.String() != peerID {
		return false
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub), []byte(signed), sig)
}

func freshTS(tsMillis int64) bool {
	d := time.Since(time.UnixMilli(tsMillis))
	if d < 0 {
		d = -d
	}
	return d <= tsSkew
}

func systemSigned(peerID string, ts int64, systemPeerID string) string {
	return fmt.Sprintf("psgw-system|%s|%d|%s", peerID, ts, systemPeerID)
}

func variantsSigned(peerID string, ts int64, variants []frontVariant, hidden []string) string {
	parts := make([]string, 0, len(variants))
	for _, v := range variants {
		parts = append(parts, strings.Join([]string{
			v.Fronters, v.Primary, v.CoFront, v.CoConscious,
			strconv.FormatInt(v.StartTime, 10), strings.Join(v.Readers, ","),
		}, "\x1f"))
	}
	return fmt.Sprintf("psgw-variants|%s|%d|%s|%s", peerID, ts, strings.Join(parts, "\x1e"), strings.Join(hidden, ","))
}

type server struct {
	cfg  *gwConfig
	st   *store
	apns *apnsClient
}

func (s *server) authed(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.APIToken != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if got != s.cfg.APIToken {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s.st.mu.Lock()
	regs := len(s.st.Regs)
	s.st.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "registrations": regs})
}

func (s *server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	var req struct {
		PeerID        string   `json:"peer_id"`
		EdPub         string   `json:"ed_pub"`
		Sig           string   `json:"sig"`
		TS            int64    `json:"ts"`
		Env           string   `json:"env"`
		ActivityToken string   `json:"activity_token"`
		DeviceToken   string   `json:"device_token"`
		Watch         []string `json:"watch"`
		Pinned        []string `json:"pinned"`
		SystemPeerID  string   `json:"system_peer_id"`
		SystemEdPub   string   `json:"system_ed_pub"`
		SystemSig     string   `json:"system_sig"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if req.Env != "prod" && req.Env != "sandbox" {
		req.Env = "prod"
	}
	if !freshTS(req.TS) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "stale timestamp"})
		return
	}
	signedNew := fmt.Sprintf("psgw-register|%s|%d|%s|%s|%s|%s|%s",
		req.PeerID, req.TS, req.Env, req.ActivityToken, req.DeviceToken,
		strings.Join(req.Watch, ","), strings.Join(req.Pinned, ","))
	signedOld := fmt.Sprintf("psgw-register|%s|%d|%s|%s|%s",
		req.PeerID, req.TS, req.Env, req.ActivityToken, strings.Join(req.Watch, ","))
	if !verifySigned(req.PeerID, req.EdPub, req.Sig, signedNew) &&
		!verifySigned(req.PeerID, req.EdPub, req.Sig, signedOld) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "bad signature"})
		return
	}
	if req.SystemPeerID != "" && !verifySigned(req.SystemPeerID, req.SystemEdPub, req.SystemSig, systemSigned(req.PeerID, req.TS, req.SystemPeerID)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "bad system signature"})
		return
	}
	if len(req.Watch) > maxWatchAll {
		req.Watch = req.Watch[:maxWatchAll]
	}
	if len(req.Pinned) > maxWatch {
		req.Pinned = req.Pinned[:maxWatch]
	}

	s.st.mu.Lock()
	if req.ActivityToken == "" && req.DeviceToken == "" && len(req.Watch) == 0 {
		delete(s.st.Regs, req.PeerID)
		s.st.dropSent(req.PeerID, nil)
	} else {
		lines := ""
		if prev, ok := s.st.Regs[req.PeerID]; ok && prev.ActivityToken == req.ActivityToken {
			lines = prev.Lines
		}
		s.st.Regs[req.PeerID] = registration{
			Env:           req.Env,
			ActivityToken: req.ActivityToken,
			DeviceToken:   req.DeviceToken,
			Watch:         req.Watch,
			Pinned:        req.Pinned,
			UpdatedAt:     time.Now().UnixMilli(),
			System:        req.SystemPeerID,
			Lines:         lines,
		}
		s.st.dropSent(req.PeerID, req.Watch)
	}
	s.st.mu.Unlock()
	s.st.persist()
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *server) handleFront(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	var req struct {
		PeerID      string         `json:"peer_id"`
		EdPub       string         `json:"ed_pub"`
		Sig         string         `json:"sig"`
		TS          int64          `json:"ts"`
		Fronters    string         `json:"fronters"`
		StartTime   int64          `json:"start_time"`
		Name        string         `json:"name"`
		Primary     string         `json:"primary"`
		CoFront     string         `json:"co_front"`
		CoConscious string         `json:"co_conscious"`
		Readers     []string       `json:"readers"`
		Variants    []frontVariant `json:"variants"`
		Hidden      []string       `json:"hidden"`
		VariantsSig string         `json:"variants_sig"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if !freshTS(req.TS) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "stale timestamp"})
		return
	}
	signedRead := fmt.Sprintf("psgw-front|%s|%d|%s|%d|%s|%s|%s|%s|%s",
		req.PeerID, req.TS, req.Fronters, req.StartTime, req.Name,
		req.Primary, req.CoFront, req.CoConscious, strings.Join(req.Readers, ","))
	signedNew := fmt.Sprintf("psgw-front|%s|%d|%s|%d|%s", req.PeerID, req.TS, req.Fronters, req.StartTime, req.Name)
	signedOld := fmt.Sprintf("psgw-front|%s|%d|%s|%d", req.PeerID, req.TS, req.Fronters, req.StartTime)
	if !verifySigned(req.PeerID, req.EdPub, req.Sig, signedRead) &&
		!verifySigned(req.PeerID, req.EdPub, req.Sig, signedNew) &&
		!verifySigned(req.PeerID, req.EdPub, req.Sig, signedOld) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "bad signature"})
		return
	}
	scoped := req.VariantsSig != ""
	if scoped && !verifySigned(req.PeerID, req.EdPub, req.VariantsSig, variantsSigned(req.PeerID, req.TS, req.Variants, req.Hidden)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "bad signature"})
		return
	}
	if !scoped {
		req.Variants = nil
		req.Hidden = nil
	}
	req.Fronters = truncateString(req.Fronters, maxFrontersLen)
	req.Name = truncateString(req.Name, maxNameLen)
	req.Primary = truncateString(req.Primary, maxFrontersLen)
	req.CoFront = truncateString(req.CoFront, maxFrontersLen)
	req.CoConscious = truncateString(req.CoConscious, maxFrontersLen)
	if len(req.Readers) > maxWatchAll {
		req.Readers = req.Readers[:maxWatchAll]
	}
	if len(req.Variants) > maxWatchAll {
		req.Variants = req.Variants[:maxWatchAll]
	}
	for i := range req.Variants {
		v := &req.Variants[i]
		v.Fronters = truncateString(v.Fronters, maxFrontersLen)
		v.Primary = truncateString(v.Primary, maxFrontersLen)
		v.CoFront = truncateString(v.CoFront, maxFrontersLen)
		v.CoConscious = truncateString(v.CoConscious, maxFrontersLen)
		if len(v.Readers) > maxWatchAll {
			v.Readers = v.Readers[:maxWatchAll]
		}
	}
	if len(req.Hidden) > maxWatchAll {
		req.Hidden = req.Hidden[:maxWatchAll]
	}

	s.st.mu.Lock()
	s.st.Fronts[req.PeerID] = frontCacheEntry{
		Fronters:    req.Fronters,
		StartTime:   req.StartTime,
		Name:        req.Name,
		At:          time.Now().UnixMilli(),
		AuthoredAt:  req.TS,
		Primary:     req.Primary,
		CoFront:     req.CoFront,
		CoConscious: req.CoConscious,
		Readers:     req.Readers,
		Scoped:      scoped,
		Variants:    req.Variants,
		Hidden:      req.Hidden,
	}
	var wait time.Duration
	if last, seen := s.st.lastFanout[req.PeerID]; seen {
		if since := time.Since(last); since < minFanoutInterval {
			wait = minFanoutInterval - since
		}
	}
	throttled := wait > 0
	schedule := throttled && !s.st.pending[req.PeerID]
	if schedule {
		s.st.pending[req.PeerID] = true
	}
	s.st.mu.Unlock()

	sender := req.PeerID
	if !throttled {
		s.fanout(sender)
	} else if schedule {
		time.AfterFunc(wait, func() { s.fanout(sender) })
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "throttled": throttled})
}

func (s *server) fanout(sender string) {
	s.st.mu.Lock()
	delete(s.st.pending, sender)
	entry, ok := s.st.Fronts[sender]
	if !ok {
		s.st.mu.Unlock()
		return
	}
	s.st.lastFanout[sender] = time.Now()
	targets := s.st.targets(sender, entry, s.cfg.Production)
	s.st.mu.Unlock()
	s.st.persist()
	go s.push(sender, targets)
}

func (s *server) push(sender string, targets []pushTarget) {
	type deadToken struct{ peer, token, kind string }
	var dead []deadToken
	for _, t := range targets {
		var status int
		var err error
		if t.kind == "activity" {
			status, err = s.apns.pushLiveActivity(t.production, t.token, map[string]any{"lines": t.lines})
		} else {
			status, err = s.apns.pushAlert(t.production, t.token, t.title, t.body, sender)
		}
		if err == nil {
			continue
		}
		tokenDead := status == http.StatusGone ||
			(status == http.StatusBadRequest && (strings.Contains(err.Error(), "BadDeviceToken") || strings.Contains(err.Error(), "DeviceTokenNotForTopic") || strings.Contains(err.Error(), "Unregistered")))
		if tokenDead {
			dead = append(dead, deadToken{peer: t.peer, token: t.token, kind: t.kind})
			log.Printf("gateway: %s token expired (apns %d), unregistering until re-register", t.kind, status)
		} else {
			log.Printf("gateway: push failed: %v", err)
		}
	}
	if len(dead) == 0 {
		return
	}
	changed := false
	s.st.mu.Lock()
	for _, d := range dead {
		reg, ok := s.st.Regs[d.peer]
		if !ok {
			continue
		}
		if d.kind == "activity" && reg.ActivityToken == d.token {
			reg.ActivityToken = ""
			reg.Lines = ""
			s.st.Regs[d.peer] = reg
			changed = true
		} else if d.kind == "alert" && reg.DeviceToken == d.token {
			reg.DeviceToken = ""
			s.st.Regs[d.peer] = reg
			s.st.dropSent(d.peer, nil)
			changed = true
		}
	}
	s.st.mu.Unlock()
	if changed {
		s.st.persist()
	}
}

func (s *server) handleFronts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	var req struct {
		PeerID string   `json:"peer_id"`
		EdPub  string   `json:"ed_pub"`
		Sig    string   `json:"sig"`
		TS     int64    `json:"ts"`
		Peers  []string `json:"peers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if !freshTS(req.TS) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "stale timestamp"})
		return
	}
	signed := fmt.Sprintf("psgw-fronts|%s|%d|%s", req.PeerID, req.TS, strings.Join(req.Peers, ","))
	if !verifySigned(req.PeerID, req.EdPub, req.Sig, signed) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "bad signature"})
		return
	}
	if len(req.Peers) > maxWatchAll {
		req.Peers = req.Peers[:maxWatchAll]
	}

	type frontOut struct {
		Fronters    string `json:"fronters"`
		Primary     string `json:"primary,omitempty"`
		CoFront     string `json:"co_front,omitempty"`
		CoConscious string `json:"co_conscious,omitempty"`
		StartTime   int64  `json:"start_time"`
		Name        string `json:"name"`
		At          int64  `json:"at"`
		AuthoredAt  int64  `json:"authored_at,omitempty"`
	}
	out := map[string]frontOut{}
	now := time.Now()
	s.st.mu.Lock()
	for _, pid := range req.Peers {
		if pid == req.PeerID {
			continue
		}
		f, ok := s.st.Fronts[pid]
		if !ok || now.Sub(time.UnixMilli(f.At)) > frontCacheTTL {
			continue
		}
		v, ok := f.viewForReader(req.PeerID)
		if !ok {
			continue
		}
		out[pid] = frontOut{
			Fronters:    v.Fronters,
			Primary:     v.Primary,
			CoFront:     v.CoFront,
			CoConscious: v.CoConscious,
			StartTime:   v.StartTime,
			Name:        f.Name,
			At:          f.At,
			AuthoredAt:  f.AuthoredAt,
		}
	}
	s.st.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"fronts": out})
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func truncateString(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	runes := []rune(s)
	return string(runes[:max-1]) + "…"
}

func main() {
	configPath := flag.String("config", "./gateway.yaml", "path to gateway config")
	flag.Parse()

	cfg := defaultConfig()
	raw, err := os.ReadFile(*configPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Fatalf("read config: %v", err)
		}
		out, mErr := yaml.Marshal(cfg)
		if mErr != nil {
			log.Fatalf("marshal default config: %v", mErr)
		}
		if wErr := os.WriteFile(*configPath, out, 0o600); wErr != nil {
			log.Fatalf("write default config: %v", wErr)
		}
		fmt.Println("=====================================================")
		fmt.Println(" Plural Star Gateway - first run")
		fmt.Printf(" Wrote default config to: %s\n", *configPath)
		fmt.Println(" Fill in apns_key_path / apns_key_id / apple_team_id, then restart.")
		fmt.Println("=====================================================")
		return
	}
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}
	if cfg.APNsKeyID == "" || cfg.AppleTeamID == "" {
		log.Fatalf("gateway: apns_key_id and apple_team_id are required in %s", *configPath)
	}

	apns, err := newAPNSClient(cfg.APNsKeyPath, cfg.APNsKeyID, cfg.AppleTeamID, cfg.BundleID)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}

	dataPath := cfg.DataPath
	if !filepath.IsAbs(dataPath) {
		dataPath = filepath.Join(filepath.Dir(*configPath), filepath.Base(dataPath))
	}
	st := newStore(dataPath)

	s := &server{cfg: cfg, st: st, apns: apns}
	mux := http.NewServeMux()
	mux.HandleFunc("/gw/health", s.authed(s.handleHealth))
	mux.HandleFunc("/gw/register", s.authed(s.handleRegister))
	mux.HandleFunc("/gw/front", s.authed(s.handleFront))
	mux.HandleFunc("/gw/fronts", s.authed(s.handleFronts))

	addr := fmt.Sprintf("%s:%d", cfg.ListenHost, cfg.ListenPort)
	log.Printf("gateway: listening on %s (bundle %s, production=%v)", addr, cfg.BundleID, cfg.Production)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
