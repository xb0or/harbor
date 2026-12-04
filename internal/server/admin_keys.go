package server

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"harbor/internal/normalize"
)

func (s *Server) handleListKeys(w http.ResponseWriter, r *http.Request) {
	keys := s.keys.List()
	sort.Slice(keys, func(i, j int) bool { return keys[i].CreatedAt.Before(keys[j].CreatedAt) })
	type outKey struct {
		ID            string   `json:"id"`
		Name          string   `json:"name,omitempty"`
		Prefix        string   `json:"prefix"`
		Status        string   `json:"status"`
		AllowedModels []string `json:"allowed_models"`
		CreatedAt     string   `json:"created_at"`
		ExpiresAt     string   `json:"expires_at,omitempty"`
	}
	out := make([]outKey, 0, len(keys))
	for _, k := range keys {
		item := outKey{
			ID: k.ID, Name: k.Name, Prefix: k.Prefix, Status: string(k.EffectiveStatus()),
			AllowedModels: k.AllowedModels,
			CreatedAt:     k.CreatedAt.Format(time.RFC3339),
		}
		if !k.ExpiresAt.IsZero() {
			item.ExpiresAt = k.ExpiresAt.Format(time.RFC3339)
		}
		out = append(out, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": out})
}

func (s *Server) handleCreateKey(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name          string   `json:"name"`
		AllowedModels []string `json:"allowed_models"`
		ExpiresAt     string   `json:"expires_at"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	name, err := normalizeKeyName(req.Name)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	expiresAt, err := parseKeyExpiry(req.ExpiresAt)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	secret := "hr-" + randomHex(16)
	k := s.keys.Add(secret, req.AllowedModels)
	if name != "" || !expiresAt.IsZero() {
		k = s.keys.SetMetadata(k.ID, name, expiresAt)
	}
	if err := s.persistKeySecret(k, secret); err != nil {
		s.log.Error("persist key failed", "id", k.ID, "err", err.Error())
		s.keys.Delete(k.ID)
		s.writeError(w, s.newRequestID(), normalize.New(normalize.ErrInternal, "persist key failed"))
		return
	}
	resp := map[string]any{
		"id":     k.ID,
		"prefix": k.Prefix,
		"secret": secret,
	}
	if k.Name != "" {
		resp["name"] = k.Name
	}
	if !k.ExpiresAt.IsZero() {
		resp["expires_at"] = k.ExpiresAt.Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.keys.Delete(id) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	if s.store != nil {
		if err := s.store.DeleteKey(id); err != nil {
			s.log.Warn("persist key delete failed", "id", id, "err", err.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "deleted": true})
}

func (s *Server) handleUpdateKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Name          *string   `json:"name"`
		AllowedModels *[]string `json:"allowed_models"`
		ExpiresAt     *string   `json:"expires_at"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	current, ok := s.keys.Get(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	name := current.Name
	if req.Name != nil {
		var err error
		name, err = normalizeKeyName(*req.Name)
		if err != nil {
			s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
			return
		}
	}
	expiresAt := current.ExpiresAt
	if req.ExpiresAt != nil {
		var err error
		expiresAt, err = parseKeyExpiry(*req.ExpiresAt)
		if err != nil {
			s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
			return
		}
	}
	if req.AllowedModels != nil {
		if !s.keys.Update(id, *req.AllowedModels) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
			return
		}
	}
	updated := s.keys.SetMetadata(id, name, expiresAt)
	if updated == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	if s.store != nil {
		s.persistKey(updated)
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "updated": true})
}

// handleKeySecret GET /api/keys/{id}/secret —— 管理台二次复制完整 Key。
func (s *Server) handleKeySecret(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret, ok := s.keys.SecretFor(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "secret unavailable"})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "secret": secret})
}

// handleRotateKey POST /api/keys/{id}/rotate —— 保留 Key 元数据，替换 secret。
// 旧 secret 立即失效；新 secret 只在本次响应和后续 /secret 接口中可见。
func (s *Server) handleRotateKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret := "hr-" + randomHex(16)
	rotated, oldSecret, ok := s.keys.Rotate(id, secret)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	if s.store != nil {
		if err := s.persistKeySecret(rotated, secret); err != nil {
			s.log.Error("persist rotated key failed", "id", id, "err", err.Error())
			if oldSecret != "" {
				if _, _, restored := s.keys.Rotate(id, oldSecret); !restored {
					s.log.Error("rollback rotated key failed", "id", id)
				}
			}
			s.writeError(w, s.newRequestID(), normalize.New(normalize.ErrInternal, "persist rotated key failed"))
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	resp := map[string]any{
		"id":      rotated.ID,
		"prefix":  rotated.Prefix,
		"secret":  secret,
		"rotated": true,
	}
	if rotated.Name != "" {
		resp["name"] = rotated.Name
	}
	if !rotated.ExpiresAt.IsZero() {
		resp["expires_at"] = rotated.ExpiresAt.Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, resp)
}

func normalizeKeyName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if len(name) > 64 {
		return "", fmt.Errorf("key 名称最长 64 字符")
	}
	if strings.ContainsAny(name, "\r\n\t") {
		return "", fmt.Errorf("key 名称不能包含换行或制表符")
	}
	return name, nil
}

// parseKeyExpiry 接受 RFC3339、YYYY-MM-DD 或 YYYY-MM-DDTHH:MM；空 = 永不过期。
func parseKeyExpiry(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04", "2006-01-02 15:04", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, raw, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("到期时间格式无效，使用 RFC3339 或 YYYY-MM-DD")
}

func (s *Server) handleBanKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.keys.Ban(id) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	if s.store != nil {
		if err := s.store.SetKeyStatus(id, "banned"); err != nil && err != sql.ErrNoRows {
			s.log.Warn("persist key ban failed", "id", id, "err", err.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": "banned"})
}

func (s *Server) handleUnbanKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.keys.Unban(id) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	if s.store != nil {
		if err := s.store.SetKeyStatus(id, "active"); err != nil && err != sql.ErrNoRows {
			s.log.Warn("persist key unban failed", "id", id, "err", err.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": "active"})
}
