package server

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"harbor/internal/db"
	"harbor/internal/provider"
)

func (s *Server) handleListProviders(w http.ResponseWriter, r *http.Request) {
	type credView struct {
		ID            string `json:"id"`
		Hint          string `json:"hint,omitempty"`
		Status        string `json:"status"`
		State         string `json:"state"`
		ProxyID       string `json:"proxy_id,omitempty"`
		CooldownUntil string `json:"cooldown_until,omitempty"`
	}
	type provView struct {
		Name        string            `json:"name"`
		Type        string            `json:"type"`
		BaseURL     string            `json:"base_url"`
		Models      []string          `json:"models"`
		Concurrency int               `json:"concurrency"`
		RPM         int               `json:"rpm"`
		TPM         int64             `json:"tpm"`
		TPH         int64             `json:"tph"`
		TPD         int64             `json:"tpd"`
		Headers     map[string]string `json:"headers,omitempty"`
		PassHeaders bool              `json:"pass_headers"`
		ProxyID     string            `json:"proxy_id,omitempty"`
		Enabled     bool              `json:"enabled"`
		Available   bool              `json:"available"`
		NextRecover string            `json:"next_recover,omitempty"`
		Credentials []credView        `json:"credentials"`
	}
	out := make([]provView, 0, len(s.mgr.Providers()))
	for _, p := range s.mgr.Providers() {
		view := p.Snapshot()
		v := provView{
			Name: view.Name, Type: view.Type, BaseURL: view.BaseURL,
			Models: view.Models, Concurrency: view.Concurrency, RPM: view.RPM,
			TPM: view.TPM, TPH: view.TPH, TPD: view.TPD,
			Headers: view.Headers, PassHeaders: view.PassHeaders,
			ProxyID: view.ProxyID,
			Enabled: !view.Disabled, Available: p.Available(),
		}
		v.NextRecover = p.NextRecover().Format(time.RFC3339)
		for _, c := range p.Credentials() {
			cv := credView{ID: c.ID, Hint: credHint(c.Secret), Status: c.StatusLabel(), State: credState(c.Status), ProxyID: c.ProxyID}
			if !c.CooldownUntil.IsZero() {
				cv.CooldownUntil = c.CooldownUntil.Format(time.RFC3339)
			}
			v.Credentials = append(v.Credentials, cv)
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{"providers": out})
}

func credState(st provider.CredStatus) string {
	switch st {
	case provider.CredCooling:
		return "cooling"
	case provider.CredDisabled:
		return "disabled"
	default:
		return "active"
	}
}

func credHint(secret string) string {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return ""
	}
	if len(secret) <= 10 {
		return "••••"
	}
	return secret[:4] + "…" + secret[len(secret)-4:]
}

func (s *Server) handleCreateProvider(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string            `json:"name"`
		Type        string            `json:"type"`
		BaseURL     string            `json:"base_url"`
		Models      []string          `json:"models"`
		Credentials []string          `json:"credentials"`
		Concurrency int               `json:"concurrency"`
		RPM         int               `json:"rpm"`
		TPM         int64             `json:"tpm"`
		TPH         int64             `json:"tph"`
		TPD         int64             `json:"tpd"`
		Headers     map[string]string `json:"headers"`
		PassHeaders bool              `json:"pass_headers"`
		ProxyID     string            `json:"proxy_id"`
		Enabled     *bool             `json:"enabled"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if req.Name == "" || req.Type == "" || req.BaseURL == "" {
		s.writeError(w, s.newRequestID(), invalidRequestErr("name, type, base_url required"))
		return
	}
	if _, err := validatePublicProviderURL(req.BaseURL); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if err := validateUpstreamHeaders(req.Headers); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if err := s.validateProxyID(req.ProxyID); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if _, exists := s.mgr.Get(req.Name); exists {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "provider already exists"})
		return
	}
	p := provider.New(req.Name, req.Type, req.BaseURL, req.Models, req.Credentials,
		s.cfg.Limits.RequestTimeoutDuration(), s.cfg.Limits.ProviderCooldownDuration(),
		req.Concurrency, req.RPM, req.TPM, req.TPH, req.TPD)
	// 管理台创建的上游走连接层 SSRF 防护（只连公网地址）。
	p.SetPublicOnly(true)
	p.UpdateHeaders(req.Headers, req.PassHeaders)
	p.SetProxyID(req.ProxyID)
	if req.Enabled != nil {
		p.SetEnabled(*req.Enabled)
	}
	s.mgr.AddProvider(p)
	s.persistProvider(p)
	s.refreshQueueLimits()
	for _, c := range p.Credentials() {
		s.persistSingleCredential(p.Name, c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": req.Name, "created": true})
}

func (s *Server) handleUpdateProvider(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		BaseURL     *string           `json:"base_url"`
		Models      []string          `json:"models"`
		Concurrency *int              `json:"concurrency"`
		RPM         *int              `json:"rpm"`
		TPM         *int64            `json:"tpm"`
		TPH         *int64            `json:"tph"`
		TPD         *int64            `json:"tpd"`
		Headers     map[string]string `json:"headers"`
		PassHeaders *bool             `json:"pass_headers"`
		ProxyID     *string           `json:"proxy_id"`
		Enabled     *bool             `json:"enabled"`
		Type        *string           `json:"type"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if req.ProxyID != nil {
		if err := s.validateProxyID(*req.ProxyID); err != nil {
			s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
			return
		}
	}
	if req.BaseURL != nil && *req.BaseURL != "" {
		if _, err := validatePublicProviderURL(*req.BaseURL); err != nil {
			s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
			return
		}
		p.UpdateBaseURL(*req.BaseURL)
		p.SetPublicOnly(true)
	}
	if req.Type != nil && strings.TrimSpace(*req.Type) != "" {
		p.UpdateType(strings.TrimSpace(*req.Type))
	}
	if req.Enabled != nil {
		p.SetEnabled(*req.Enabled)
	}
	if req.ProxyID != nil {
		p.SetProxyID(*req.ProxyID)
	}
	if req.Models != nil {
		p.UpdateModels(req.Models)
	}
	if req.Headers != nil || req.PassHeaders != nil {
		if err := validateUpstreamHeaders(req.Headers); err != nil {
			s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
			return
		}
		headers, pass := p.HeaderConfig()
		if req.Headers != nil {
			headers = req.Headers
		}
		if req.PassHeaders != nil {
			pass = *req.PassHeaders
		}
		p.UpdateHeaders(headers, pass)
	}
	lim := p.Limits()
	if req.Concurrency != nil {
		lim.Concurrency = *req.Concurrency
	}
	if req.RPM != nil {
		lim.RPM = *req.RPM
	}
	if req.TPM != nil {
		lim.TPM = *req.TPM
	}
	if req.TPH != nil {
		lim.TPH = *req.TPH
	}
	if req.TPD != nil {
		lim.TPD = *req.TPD
	}
	p.UpdateLimits(lim.Concurrency, lim.RPM, lim.TPM, lim.TPH, lim.TPD)
	s.persistProvider(p)
	s.refreshQueueLimits()
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "updated": true})
}

func (s *Server) handleDeleteProvider(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	routes := s.mgr.Routes()
	if !s.mgr.RemoveProvider(name) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	s.refreshQueueLimits()
	if s.store != nil {
		if err := s.store.DeleteProvider(name); err != nil {
			s.log.Warn("persist provider delete failed", "name", name, "err", err.Error())
		}
		for model, mappings := range routes {
			kept := make([]db.ModelMapping, 0, len(mappings))
			removed := false
			for _, mapping := range mappings {
				if mapping.Provider == name {
					removed = true
					continue
				}
				kept = append(kept, db.ModelMapping{Provider: mapping.Provider, UpstreamModel: mapping.UpstreamModel})
			}
			if !removed {
				continue
			}
			if len(kept) == 0 {
				if err := s.store.DeleteRoute(model); err != nil {
					s.log.Warn("persist route delete failed", "model", model, "err", err.Error())
				}
			} else if err := s.store.UpsertRoute(model, kept); err != nil {
				s.log.Warn("persist route update failed", "model", model, "err", err.Error())
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "deleted": true})
}

func (s *Server) handleAddCredential(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		Secret  string `json:"secret"`
		ProxyID string `json:"proxy_id"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if req.Secret == "" {
		s.writeError(w, s.newRequestID(), invalidRequestErr("secret required"))
		return
	}
	if err := s.validateProxyID(req.ProxyID); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	c := p.AddCredentialWithProxy(req.Secret, req.ProxyID)
	if s.store != nil {
		s.persistSingleCredential(p.Name, c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": c.ID, "added": true})
}

func (s *Server) handleRemoveCredential(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	credID := r.PathValue("credID")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	if !p.RemoveCredential(credID) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "credential not found"})
		return
	}
	if s.store != nil {
		if err := s.store.DeleteCredential(name, credID); err != nil && err != sql.ErrNoRows {
			s.log.Warn("persist credential delete failed", "provider", name, "id", credID, "err", err.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": credID, "deleted": true})
}

// handleSetProviderEnabled PUT /api/providers/{name}/enabled
func (s *Server) handleSetProviderEnabled(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.Enabled == nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("enabled required"))
		return
	}
	p.SetEnabled(*req.Enabled)
	s.persistProvider(p)
	s.refreshQueueLimits()
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "enabled": p.Enabled()})
}

// handleRestoreProvider POST /api/providers/{name}/restore
// 手动恢复：重新启用 Provider，并把全部凭证恢复为 active、清空冷却。
func (s *Server) handleRestoreProvider(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	p.SetEnabled(true)
	restored := p.RestoreAllCredentials()
	s.persistProvider(p)
	s.refreshQueueLimits()
	for _, c := range p.Credentials() {
		s.persistSingleCredential(p.Name, c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "enabled": true, "restored": restored})
}

// handleSetCredentialEnabled PUT /api/providers/{name}/credentials/{credID}/enabled
func (s *Server) handleSetCredentialEnabled(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	credID := r.PathValue("credID")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.Enabled == nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("enabled required"))
		return
	}
	c, ok := p.SetCredentialEnabled(credID, *req.Enabled)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "credential not found"})
		return
	}
	s.persistSingleCredential(name, c)
	writeJSON(w, http.StatusOK, map[string]any{"id": credID, "enabled": *req.Enabled, "state": credState(c.Status)})
}

// handleSetCredentialProxy PUT /api/providers/{name}/credentials/{credID}/proxy
func (s *Server) handleSetCredentialProxy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	credID := r.PathValue("credID")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		ProxyID string `json:"proxy_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	req.ProxyID = strings.TrimSpace(req.ProxyID)
	if err := s.validateProxyID(req.ProxyID); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	c, ok := p.SetCredentialProxy(credID, req.ProxyID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "credential not found"})
		return
	}
	s.persistSingleCredential(name, c)
	writeJSON(w, http.StatusOK, map[string]any{"id": credID, "proxy_id": c.ProxyID})
}

// validateUpstreamHeaders 校验自定义上游请求头，阻止换行注入与危险头。
func validateUpstreamHeaders(headers map[string]string) error {
	if len(headers) > 32 {
		return fmt.Errorf("自定义请求头最多 32 个")
	}
	blocked := map[string]bool{
		"host": true, "content-length": true, "connection": true,
		"transfer-encoding": true, "upgrade": true, "proxy-authorization": true,
	}
	for name, value := range headers {
		name = strings.TrimSpace(name)
		if name == "" || len(name) > 128 {
			return fmt.Errorf("请求头名称无效")
		}
		if blocked[strings.ToLower(name)] {
			return fmt.Errorf("请求头 %s 不允许自定义", name)
		}
		for _, r := range name {
			valid := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
				strings.ContainsRune("!#$%&'*+-.^_`|~", r)
			if !valid {
				return fmt.Errorf("请求头名称 %q 含非法字符", name)
			}
		}
		if len(value) > 4096 || strings.ContainsAny(value, "\r\n") {
			return fmt.Errorf("请求头 %s 的值非法", name)
		}
	}
	return nil
}

func (s *Server) handleReorderProviders(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Names []string `json:"names"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if !s.mgr.ReorderProviders(req.Names) {
		s.writeError(w, s.newRequestID(), invalidRequestErr("names 必须覆盖全部现有上游"))
		return
	}
	if s.store != nil {
		if err := s.store.SetProviderOrder(req.Names); err != nil {
			s.log.Warn("persist provider order failed", "err", err.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"names": req.Names, "reordered": true})
}

func (s *Server) handleProbeModels(w http.ResponseWriter, r *http.Request) {
	var req struct {
		BaseURL    string `json:"base_url"`
		Credential string `json:"credential"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	if req.BaseURL == "" || req.Credential == "" {
		s.writeError(w, s.newRequestID(), invalidRequestErr("base_url and credential required"))
		return
	}
	baseURL, err := validatePublicProviderURL(req.BaseURL)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	endpoint := strings.TrimSuffix(baseURL.String(), "/") + "/models"
	httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, endpoint, nil)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	httpReq.Header.Set("Authorization", "Bearer "+req.Credential)
	resp, err := newSafeProbeClient(15 * time.Second).Do(httpReq)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("upstream request failed: "+err.Error()))
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		s.writeError(w, s.newRequestID(), invalidRequestErr("upstream returned "+strconv.Itoa(resp.StatusCode)))
		return
	}
	const maxProbeResponse = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxProbeResponse+1))
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("read upstream response failed"))
		return
	}
	if len(raw) > maxProbeResponse {
		s.writeError(w, s.newRequestID(), invalidRequestErr("upstream response too large"))
		return
	}
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("invalid upstream response"))
		return
	}
	models := make([]string, 0, len(body.Data))
	for _, m := range body.Data {
		if m.ID != "" {
			models = append(models, m.ID)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": models})
}
