// Package netproxy 提供出站代理拨号与 Clash 订阅解析。
// HTTP/SOCKS5 使用轻量原生实现；SS/VMess/VLESS/Trojan/Hysteria2/TUIC 等
// 协议节点通过 Mihomo 出站适配器拨号。
package netproxy

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	mhAdapter "github.com/metacubex/mihomo/adapter"
	C "github.com/metacubex/mihomo/constant"
	"gopkg.in/yaml.v3"
)

// Node 是一个可用的出站代理节点。
type Node struct {
	ID       string         `json:"id"`
	Name     string         `json:"name"`
	Type     string         `json:"type"` // http | socks5 | ss | vmess | vless | trojan | hysteria2 | ...
	Host     string         `json:"host"`
	Port     int            `json:"port"`
	Username string         `json:"username,omitempty"`
	Password string         `json:"password,omitempty"`
	Raw      map[string]any `json:"raw,omitempty"` // 协议参数（UUID/cipher/TLS 等）；API 视图会移除
}

var knownTypes = map[string]bool{
	"http": true, "https": true, "socks5": true, "socks": true,
	"ss": true, "ssr": true, "vmess": true, "vless": true, "trojan": true,
	"hysteria": true, "hysteria2": true, "tuic": true, "snell": true,
	"wireguard": true, "ssh": true, "anytls": true, "mieru": true,
	"shadowtls": true, "shadowquic": true, "masque": true, "sudoku": true,
}

// IsKnownType 返回 Clash 节点类型是否在支持列表内。
func IsKnownType(typ string) bool { return knownTypes[strings.ToLower(strings.TrimSpace(typ))] }

// Dialer 返回一个符合 net.Dialer.DialContext 签名的代理拨号器。
func Dialer(node Node) (func(ctx context.Context, network, addr string) (net.Conn, error), error) {
	dial, _, err := DialerWithClose(node)
	return dial, err
}

// DialerWithClose 同 Dialer，并返回释放底层协议资源的函数。
func DialerWithClose(node Node) (func(ctx context.Context, network, addr string) (net.Conn, error), func(), error) {
	switch strings.ToLower(strings.TrimSpace(node.Type)) {
	case "http", "https":
		dial, err := httpDialer(node)
		return dial, func() {}, err
	case "socks5", "socks":
		dial, err := socks5Dialer(node)
		return dial, func() {}, err
	default:
		return mihomoDialer(node)
	}
}

func proxyAddress(node Node) string {
	return net.JoinHostPort(node.Host, strconv.Itoa(node.Port))
}

func httpDialer(node Node) (func(context.Context, string, string) (net.Conn, error), error) {
	if node.Host == "" || node.Port <= 0 || node.Port > 65535 {
		return nil, fmt.Errorf("invalid http proxy address")
	}
	proxyAddr := proxyAddress(node)
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		d := &net.Dialer{Timeout: 15 * time.Second}
		conn, err := d.DialContext(ctx, "tcp", proxyAddr)
		if err != nil {
			return nil, err
		}
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		var b strings.Builder
		fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", addr, addr)
		if node.Username != "" || node.Password != "" {
			auth := base64.StdEncoding.EncodeToString([]byte(node.Username + ":" + node.Password))
			fmt.Fprintf(&b, "Proxy-Authorization: Basic %s\r\n", auth)
		}
		b.WriteString("\r\n")
		if _, err := io.WriteString(conn, b.String()); err != nil {
			conn.Close()
			return nil, err
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("http proxy handshake: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			conn.Close()
			return nil, fmt.Errorf("http proxy returned %d", resp.StatusCode)
		}
		_ = conn.SetDeadline(time.Time{})
		return conn, nil
	}, nil
}

func socks5Dialer(node Node) (func(context.Context, string, string) (net.Conn, error), error) {
	if node.Host == "" || node.Port <= 0 || node.Port > 65535 {
		return nil, fmt.Errorf("invalid socks5 proxy address")
	}
	proxyAddr := proxyAddress(node)
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		d := &net.Dialer{Timeout: 15 * time.Second}
		conn, err := d.DialContext(ctx, "tcp", proxyAddr)
		if err != nil {
			return nil, err
		}
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		if err := socks5Handshake(conn, node, addr); err != nil {
			conn.Close()
			return nil, err
		}
		_ = conn.SetDeadline(time.Time{})
		return conn, nil
	}, nil
}

// mihomoDialer 用 Mihomo 的出站适配器支持 Clash 的 SS/VMess/VLESS/Trojan/Hysteria2/TUIC 等类型。
func mihomoDialer(node Node) (func(context.Context, string, string) (net.Conn, error), func(), error) {
	typ := strings.ToLower(strings.TrimSpace(node.Type))
	if !IsKnownType(typ) {
		return nil, nil, fmt.Errorf("unsupported proxy type %q", node.Type)
	}
	if len(node.Raw) == 0 {
		return nil, nil, fmt.Errorf("proxy type %q requires imported protocol options", node.Type)
	}
	mapping := make(map[string]any, len(node.Raw)+4)
	for k, v := range node.Raw {
		mapping[k] = v
	}
	mapping["type"] = typ
	mapping["server"] = node.Host
	mapping["port"] = node.Port
	if strings.TrimSpace(node.Name) != "" {
		mapping["name"] = node.Name
	} else {
		mapping["name"] = net.JoinHostPort(node.Host, strconv.Itoa(node.Port))
	}
	proxy, err := mhAdapter.ParseProxy(mapping)
	if err != nil {
		return nil, nil, fmt.Errorf("build %s proxy: %w", typ, err)
	}
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if network != "" && network != "tcp" && network != "tcp4" && network != "tcp6" {
			return nil, fmt.Errorf("proxy %s only supports tcp", typ)
		}
		host, portText, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		port, err := strconv.Atoi(portText)
		if err != nil || port < 1 || port > 65535 {
			return nil, fmt.Errorf("invalid target port")
		}
		meta := &C.Metadata{
			NetWork: C.TCP,
			Type:    C.SOCKS5,
			Host:    host,
			DstPort: uint16(port),
		}
		if ip := net.ParseIP(host); ip != nil {
			if addr, err := netip.ParseAddr(host); err == nil {
				meta.DstIP = addr
				meta.Host = ""
			}
		}
		conn, err := proxy.DialContext(ctx, meta)
		if err != nil {
			return nil, err
		}
		return conn, nil
	}
	return dial, func() { _ = proxy.Close() }, nil
}

func socks5Handshake(conn net.Conn, node Node, target string) error {
	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid target port")
	}
	methods := []byte{0x00}
	if node.Username != "" || node.Password != "" {
		methods = append(methods, 0x02)
	}
	greeting := append([]byte{0x05, byte(len(methods))}, methods...)
	if _, err := conn.Write(greeting); err != nil {
		return err
	}
	reply := make([]byte, 2)
	if _, err := io.ReadFull(conn, reply); err != nil {
		return err
	}
	if reply[0] != 0x05 {
		return fmt.Errorf("socks5 bad version")
	}
	switch reply[1] {
	case 0x00:
	case 0x02:
		user := []byte(node.Username)
		pass := []byte(node.Password)
		if len(user) > 255 || len(pass) > 255 {
			return fmt.Errorf("socks5 credential too long")
		}
		msg := append([]byte{0x01, byte(len(user))}, user...)
		msg = append(msg, byte(len(pass)))
		msg = append(msg, pass...)
		if _, err := conn.Write(msg); err != nil {
			return err
		}
		if _, err := io.ReadFull(conn, reply); err != nil {
			return err
		}
		if reply[0] != 0x01 || reply[1] != 0x00 {
			return fmt.Errorf("socks5 auth failed")
		}
	default:
		return fmt.Errorf("socks5 no acceptable auth method")
	}

	req := []byte{0x05, 0x01, 0x00}
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			req = append(req, 0x01)
			req = append(req, v4...)
		} else {
			req = append(req, 0x04)
			req = append(req, ip.To16()...)
		}
	} else {
		if len(host) > 255 {
			return fmt.Errorf("socks5 target host too long")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, []byte(host)...)
	}
	req = append(req, byte(port>>8), byte(port))
	if _, err := conn.Write(req); err != nil {
		return err
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		return err
	}
	if head[0] != 0x05 || head[1] != 0x00 {
		return fmt.Errorf("socks5 connect failed (code=%d)", head[1])
	}
	var addrLen int
	switch head[3] {
	case 0x01:
		addrLen = 4
	case 0x04:
		addrLen = 16
	case 0x03:
		n := make([]byte, 1)
		if _, err := io.ReadFull(conn, n); err != nil {
			return err
		}
		addrLen = int(n[0])
	default:
		return fmt.Errorf("socks5 bad address type")
	}
	if _, err := io.ReadFull(conn, make([]byte, addrLen+2)); err != nil {
		return err
	}
	return nil
}

type clashDocument struct {
	Proxies []map[string]any `yaml:"proxies"`
}

// ParseClash 解析 Clash 订阅里的全部可识别节点类型（SS/SSR/VMess/VLESS/Trojan/Hysteria2/TUIC 等）。
func ParseClash(data []byte) ([]Node, error) {
	var doc clashDocument
	if err := yaml.Unmarshal(data, &doc); err != nil || len(doc.Proxies) == 0 {
		// 部分订阅返回 base64 包裹的 YAML，做一次兼容解码。
		if decoded, derr := base64.StdEncoding.DecodeString(strings.TrimSpace(string(data))); derr == nil {
			var wrapped clashDocument
			if yaml.Unmarshal(decoded, &wrapped) == nil && len(wrapped.Proxies) > 0 {
				doc = wrapped
			}
		}
	}
	if len(doc.Proxies) == 0 {
		return nil, fmt.Errorf("parse clash subscription: no proxies")
	}
	out := make([]Node, 0, len(doc.Proxies))
	seen := map[string]bool{}
	for _, p := range doc.Proxies {
		typ := strings.ToLower(strings.TrimSpace(asString(p["type"])))
		if typ == "" || !IsKnownType(typ) {
			continue
		}
		if typ == "socks" {
			typ = "socks5"
		}
		server := strings.TrimSpace(asString(p["server"]))
		port := asInt(p["port"])
		if server == "" || port <= 0 || port > 65535 {
			continue
		}
		name := strings.TrimSpace(asString(p["name"]))
		if name == "" {
			name = net.JoinHostPort(server, strconv.Itoa(port))
		}
		key := name + "|" + asString(p["uuid"]) + "|" + asString(p["password"]) + "|" + asString(p["cipher"])
		id := NodeID(typ, server, port, key)
		if seen[id] {
			continue
		}
		seen[id] = true
		raw := make(map[string]any, len(p))
		for k, v := range p {
			raw[k] = v
		}
		node := Node{ID: id, Name: name, Type: typ, Host: server, Port: port, Raw: raw}
		if typ == "http" || typ == "https" || typ == "socks5" {
			node.Username = asString(p["username"])
			node.Password = asString(p["password"])
		}
		out = append(out, node)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("clash subscription has no supported nodes")
	}
	return out, nil
}

func asString(v any) string {
	switch value := v.(type) {
	case string:
		return value
	case fmt.Stringer:
		return value.String()
	case nil:
		return ""
	default:
		return fmt.Sprint(value)
	}
}

func asInt(v any) int {
	switch value := v.(type) {
	case int:
		return value
	case int64:
		return int(value)
	case float64:
		return int(value)
	case uint64:
		return int(value)
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(value))
		return n
	default:
		return 0
	}
}

// FetchClash 拉取并解析 Clash 订阅。
func FetchClash(ctx context.Context, rawURL string, timeout time.Duration) ([]Node, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, fmt.Errorf("clash subscription url is required")
	}
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch clash subscription: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("clash subscription returned %d", resp.StatusCode)
	}
	const maxBody = 4 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("clash subscription too large")
	}
	return ParseClash(body)
}

// NodeID 生成稳定的节点 ID（用于 UI 选择与去重）。
func NodeID(typ, host string, port int, user string) string {
	sum := sha1.Sum([]byte(typ + "|" + host + "|" + strconv.Itoa(port) + "|" + user))
	return hex.EncodeToString(sum[:])[:12]
}
