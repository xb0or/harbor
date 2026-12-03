package netproxy

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// ParseProxyURLs 批量解析 socks5:// / socks5h:// / http:// / https:// 代理链接。
// 每行一个链接，空行与 # 开头的注释行忽略；URL fragment 可作为节点名称。
func ParseProxyURLs(raw string) ([]Node, error) {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	out := make([]Node, 0, len(lines))
	seen := map[string]bool{}
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// 兼容列表前缀，例如 "- socks5://..."。
		line = strings.TrimSpace(strings.TrimPrefix(line, "-"))
		u, err := url.Parse(line)
		if err != nil || u == nil {
			continue
		}
		typ := strings.ToLower(strings.TrimSpace(u.Scheme))
		switch typ {
		case "socks", "socks5", "socks5h":
			typ = "socks5"
		case "http", "https":
		default:
			continue
		}
		host := u.Hostname()
		port, err := strconv.Atoi(u.Port())
		if err != nil || host == "" || port < 1 || port > 65535 {
			continue
		}
		username, password := "", ""
		if u.User != nil {
			username = u.User.Username()
			password, _ = u.User.Password()
		}
		name := strings.TrimSpace(u.Fragment)
		if name == "" {
			name = net.JoinHostPort(host, strconv.Itoa(port))
		}
		id := NodeID(typ, host, port, username)
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, Node{
			ID: id, Name: name, Type: typ,
			Host: host, Port: port,
			Username: username, Password: password,
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid proxy URLs (supported: socks5://, socks5h://, http://, https://)")
	}
	return out, nil
}
