package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"harbor/internal/netproxy"
	"harbor/internal/provider"
)

const settingProxy = "proxy_config"

type proxySettings struct {
	Mode     string          `json:"mode"` // direct | proxy
	Active   string          `json:"active"`
	Nodes    []netproxy.Node `json:"nodes"`
	ClashURL string          `json:"clash_url"`
}

type proxyDialerEntry struct {
	dial  func(ctx context.Context, network, addr string) (net.Conn, error)
	close func()
}

func (s *Server) loadProxyConfig() {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	s.proxyCfg = proxySettings{Mode: "direct"}
	s.closeProxyDialersLocked()
	if s.store == nil {
		return
	}
	raw, err := s.store.GetSetting(settingProxy)
	if err != nil || strings.TrimSpace(raw) == "" {
		return
	}
	var cfg proxySettings
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		s.log.Warn("decode proxy config failed", "err", err.Error())
		return
	}
	s.proxyCfg = cfg
	s.rebuildProxyDialersLocked()
	s.applyProxyLocked()
}

func (s *Server) closeProxyDialersLocked() {
	for id, entry := range s.proxyDialers {
		if entry.close != nil {
			entry.close()
		}
		delete(s.proxyDialers, id)
	}
}

func (s *Server) rebuildProxyDialersLocked() {
	if s.proxyDialers == nil {
		s.proxyDialers = map[string]proxyDialerEntry{}
	}
	s.closeProxyDialersLocked()
	for _, node := range s.proxyCfg.Nodes {
		dial, closeFn, err := netproxy.DialerWithClose(node)
		if err != nil {
			s.log.Warn("build proxy node failed", "node", node.Name, "type", node.Type, "err", err.Error())
			continue
		}
		s.proxyDialers[node.ID] = proxyDialerEntry{dial: dial, close: closeFn}
	}
}

func (s *Server) lookupProxyDialer(id string) (func(context.Context, string, string) (net.Conn, error), bool) {
	s.proxyMu.RLock()
	entry, ok := s.proxyDialers[id]
	s.proxyMu.RUnlock()
	if !ok {
		return nil, false
	}
	return entry.dial, true
}

func (s *Server) applyProxyLocked() {
	if s.proxyCfg.Mode != "proxy" {
		provider.SetProxyDialer(nil)
		return
	}
	if entry, ok := s.proxyDialers[s.proxyCfg.Active]; ok && entry.dial != nil {
		provider.SetProxyDialer(entry.dial)
		s.log.Info("outbound proxy enabled", "node", s.proxyCfg.Active)
		return
	}
	provider.SetProxyDialer(nil)
}

func (s *Server) proxyView() proxySettings {
	s.proxyMu.RLock()
	defer s.proxyMu.RUnlock()
	out := s.proxyCfg
	out.Nodes = append([]netproxy.Node(nil), s.proxyCfg.Nodes...)
	for i := range out.Nodes {
		out.Nodes[i].Raw = nil
		if out.Nodes[i].Password != "" {
			out.Nodes[i].Password = "***"
		}
	}
	return out
}

func (s *Server) handleGetProxy(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.proxyView())
}

func (s *Server) handlePutProxy(w http.ResponseWriter, r *http.Request) {
	var req proxySettings
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	req.Mode = strings.ToLower(strings.TrimSpace(req.Mode))
	if req.Mode != "direct" && req.Mode != "proxy" {
		req.Mode = "direct"
	}
	seen := map[string]bool{}
	for i := range req.Nodes {
		node := &req.Nodes[i]
		node.Type = strings.ToLower(strings.TrimSpace(node.Type))
		if !netproxy.IsKnownType(node.Type) {
			s.writeError(w, s.newRequestID(), invalidRequestErr("不支持的代理类型: "+node.Type))
			return
		}
		node.Host = strings.TrimSpace(node.Host)
		node.Name = strings.TrimSpace(node.Name)
		if node.Host == "" || node.Port < 1 || node.Port > 65535 {
			s.writeError(w, s.newRequestID(), invalidRequestErr("代理地址或端口无效"))
			return
		}
		if node.ID == "" {
			node.ID = netproxy.NodeID(node.Type, node.Host, node.Port, node.Username)
		}
		if seen[node.ID] {
			s.writeError(w, s.newRequestID(), invalidRequestErr("代理节点 ID 重复"))
			return
		}
		seen[node.ID] = true
		if existing, ok := s.proxyNode(node.ID); ok {
			if node.Password == "***" || node.Password == "" {
				node.Password = existing.Password
			}
			if len(node.Raw) == 0 {
				node.Raw = existing.Raw
			}
		}
		if node.Type != "http" && node.Type != "https" && node.Type != "socks5" && len(node.Raw) == 0 {
			s.writeError(w, s.newRequestID(), invalidRequestErr("节点 "+node.Name+" 缺少协议参数，请重新导入 Clash 订阅"))
			return
		}
		if len(node.Raw) > 0 {
			node.Raw["type"] = node.Type
			node.Raw["server"] = node.Host
			node.Raw["port"] = node.Port
			if node.Name != "" {
				node.Raw["name"] = node.Name
			}
		}
	}
	if req.Mode == "proxy" {
		found := false
		for _, node := range req.Nodes {
			if node.ID != req.Active {
				continue
			}
			found = true
			dial, closeFn, err := netproxy.DialerWithClose(node)
			if err != nil {
				s.writeError(w, s.newRequestID(), invalidRequestErr("代理节点不可用: "+err.Error()))
				return
			}
			if dial == nil {
				s.writeError(w, s.newRequestID(), invalidRequestErr("代理节点拨号器无效"))
				return
			}
			if closeFn != nil {
				closeFn()
			}
			break
		}
		if !found {
			s.writeError(w, s.newRequestID(), invalidRequestErr("启用代理时必须选择一个节点"))
			return
		}
	}
	s.proxyMu.Lock()
	s.closeProxyDialersLocked()
	s.proxyCfg = req
	s.rebuildProxyDialersLocked()
	s.applyProxyLocked()
	s.proxyMu.Unlock()
	if s.store != nil {
		if payload, err := json.Marshal(req); err == nil {
			if err := s.store.SetSetting(settingProxy, string(payload)); err != nil {
				s.log.Warn("persist proxy config failed", "err", err.Error())
			}
		}
	}
	writeJSON(w, http.StatusOK, s.proxyView())
}

func (s *Server) proxyPassword(id string) string {
	s.proxyMu.RLock()
	defer s.proxyMu.RUnlock()
	for _, node := range s.proxyCfg.Nodes {
		if node.ID == id {
			return node.Password
		}
	}
	return ""
}

func (s *Server) proxyNode(id string) (netproxy.Node, bool) {
	s.proxyMu.RLock()
	defer s.proxyMu.RUnlock()
	for _, node := range s.proxyCfg.Nodes {
		if node.ID == id {
			out := node
			if len(node.Raw) > 0 {
				out.Raw = make(map[string]any, len(node.Raw))
				for k, v := range node.Raw {
					out.Raw[k] = v
				}
			}
			return out, true
		}
	}
	return netproxy.Node{}, false
}

func (s *Server) validateProxyID(id string) error {
	id = strings.TrimSpace(id)
	if id == "" || id == "direct" {
		return nil
	}
	if _, ok := s.proxyNode(id); !ok {
		return fmt.Errorf("代理节点不存在")
	}
	return nil
}

func (s *Server) handleProxyClash(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL string `json:"url"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	nodes, err := netproxy.FetchClash(r.Context(), req.URL, 20*time.Second)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

// handleProxyImportURLs POST /api/proxy/import-urls —— 批量解析 socks5/http(s) 代理链接。
func (s *Server) handleProxyImportURLs(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	nodes, err := netproxy.ParseProxyURLs(req.Text)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}
