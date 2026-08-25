package resolver

import (
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"athena/internal/config"
)

type Target struct {
	RouteName  string
	Upstream   *url.URL
	IsWS       bool
	BreakerKey string
	StripPath  string
}

type Resolved struct {
	Target    *Target
	Rewritten *http.Request
}

type Resolver interface {
	Resolve(req *http.Request) (*Resolved, error)
}

type staticRoute struct {
	cfg    config.RouteConfig
	target *Target
}

func (s *staticRoute) resolve(req *http.Request) (*Resolved, error) {
	out := req.Clone(req.Context())
	rewriteURL(out.URL, s.target.Upstream, s.cfg.PathPrefix, s.target.StripPath)
	return &Resolved{Target: s.target, Rewritten: out}, nil
}

type StaticResolver struct {
	routes []staticRoute
}

func NewStatic(routes []config.RouteConfig) (*StaticResolver, error) {
	sr := &StaticResolver{}
	for _, rc := range routes {
		if rc.Dynamic {
			continue
		}
		u, err := url.Parse(rc.Upstream)
		if err != nil {
			return nil, fmt.Errorf("route %q: %w", rc.Name, err)
		}
		key := breakerKeyFromURL(u)
		sr.routes = append(sr.routes, staticRoute{
			cfg: rc,
			target: &Target{
				RouteName:  rc.Name,
				Upstream:   u,
				IsWS:       rc.IsWebSocket(),
				BreakerKey: key,
				StripPath:  rc.StripPath,
			},
		})
	}
	sort.Slice(sr.routes, func(i, j int) bool {
		if sr.routes[i].cfg.Host != sr.routes[j].cfg.Host {
			return len(sr.routes[i].cfg.Host) > len(sr.routes[j].cfg.Host)
		}
		return len(sr.routes[i].cfg.PathPrefix) > len(sr.routes[j].cfg.PathPrefix)
	})
	return sr, nil
}

func (s *StaticResolver) Resolve(req *http.Request) (*Resolved, error) {
	host := requestHost(req)
	for i := range s.routes {
		rt := &s.routes[i]
		if rt.cfg.Host != "" && !strings.EqualFold(rt.cfg.Host, host) {
			continue
		}
		if !strings.HasPrefix(req.URL.Path, rt.cfg.PathPrefix) {
			continue
		}
		return rt.resolve(req)
	}
	return nil, nil
}

type DynamicResolver struct {
	prefix   string
	routeCfg config.RouteConfig
}

func NewDynamic(rc config.RouteConfig) *DynamicResolver {
	return &DynamicResolver{prefix: rc.PathPrefix, routeCfg: rc}
}

func (d *DynamicResolver) Resolve(req *http.Request) (*Resolved, error) {
	base := strings.TrimRight(d.prefix, "/")
	if req.URL.Path != base && !strings.HasPrefix(req.URL.Path, base+"/") {
		return nil, nil
	}

	if targetParam := req.URL.Query().Get("target"); targetParam != "" {
		return d.resolveFromTargetParam(req, targetParam, base)
	}

	reqPath := req.URL.Path
	if req.RequestURI != "" {
		if p, _, ok := strings.Cut(req.RequestURI, "?"); ok {
			reqPath = p
		} else {
			reqPath = req.RequestURI
		}
	}
	if reqPath != base && !strings.HasPrefix(reqPath, base+"/") {
		return nil, nil
	}
	rest := strings.TrimPrefix(reqPath, base+"/")
	if rest == reqPath {
		rest = ""
	}
	return d.resolveFromPath(req, rest)
}

func (d *DynamicResolver) resolveFromTargetParam(req *http.Request, targetParam string, base string) (*Resolved, error) {
	u, err := url.Parse(targetParam)
	if err != nil {
		return nil, fmt.Errorf("dynamic route %q: invalid target: %w", d.routeCfg.Name, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ws" && u.Scheme != "wss" {
		return nil, fmt.Errorf("dynamic route %q: unsupported scheme %q", d.routeCfg.Name, u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("dynamic route %q: missing host in target", d.routeCfg.Name)
	}
	isWS := u.Scheme == "ws" || u.Scheme == "wss"
	key := breakerKeyFromURL(u)
	target := &Target{
		RouteName:  d.routeCfg.Name,
		Upstream:   u,
		IsWS:       isWS,
		BreakerKey: key,
	}
	out := req.Clone(req.Context())
	out.URL.Scheme = u.Scheme
	out.URL.Host = u.Host
	out.Host = u.Host
	inPath := strings.TrimPrefix(req.URL.Path, base+"/")
	if inPath == req.URL.Path {
		inPath = ""
	}
	if inPath == "" {
		inPath = "/"
	}
	if u.Path != "" && u.Path != "/" {
		out.URL.Path = normalizePath(strings.TrimRight(u.Path, "/") + "/" + strings.TrimLeft(inPath, "/"))
	} else {
		out.URL.Path = normalizePath(inPath)
	}
	return &Resolved{Target: target, Rewritten: out}, nil
}

func (d *DynamicResolver) resolveFromPath(req *http.Request, rest string) (*Resolved, error) {
	u, newPath, err := extractUpstream(rest, req.URL.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("dynamic route %q: %w", d.routeCfg.Name, err)
	}

	isWS := u.Scheme == "ws" || u.Scheme == "wss"
	key := breakerKeyFromURL(u)
	target := &Target{
		RouteName:  d.routeCfg.Name,
		Upstream:   u,
		IsWS:       isWS,
		BreakerKey: key,
	}

	out := req.Clone(req.Context())
	out.URL.Scheme = u.Scheme
	out.URL.Host = u.Host
	out.URL.Path = newPath
	if u.RawQuery != "" && out.URL.RawQuery != "" {
		out.URL.RawQuery = u.RawQuery + "&" + out.URL.RawQuery
	} else if u.RawQuery != "" {
		out.URL.RawQuery = u.RawQuery
	}
	out.Host = u.Host

	return &Resolved{Target: target, Rewritten: out}, nil
}

func extractUpstream(rest string, originalQuery string) (*url.URL, string, error) {
	if rest == "" {
		return nil, "", fmt.Errorf("missing upstream url in path")
	}

	scheme := ""
	var body string
	switch {
	case strings.HasPrefix(rest, "http://"):
		scheme = "http"
		body = rest[len("http://"):]
	case strings.HasPrefix(rest, "https://"):
		scheme = "https"
		body = rest[len("https://"):]
	case strings.HasPrefix(rest, "ws://"):
		scheme = "ws"
		body = rest[len("ws://"):]
	case strings.HasPrefix(rest, "wss://"):
		scheme = "wss"
		body = rest[len("wss://"):]
	default:
		return nil, "", fmt.Errorf("path must start with /<prefix>/http(s):// or ws(s)://, got %q", rest)
	}

	slash := strings.IndexByte(body, '/')
	query := ""
	hostPort := body
	path := "/"
	if slash >= 0 {
		hostPort = body[:slash]
		remainder := body[slash:]
		qIdx := strings.IndexByte(remainder, '?')
		if qIdx >= 0 {
			path = remainder[:qIdx]
			query = remainder[qIdx+1:]
		} else {
			path = remainder
		}
	} else {
		qIdx := strings.IndexByte(body, '?')
		if qIdx >= 0 {
			hostPort = body[:qIdx]
			query = body[qIdx+1:]
		}
	}

	if hostPort == "" {
		return nil, "", fmt.Errorf("missing host")
	}

	raw := scheme + "://" + hostPort + path
	if query != "" {
		raw += "?" + query
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, "", err
	}
	return u, path, nil
}

type routeEntry struct {
	host       string
	pathPrefix string
	match      func(req *http.Request) (*Resolved, error)
}

type Composite struct {
	routes []routeEntry
}

func NewComposite(routes []config.RouteConfig) (*Composite, error) {
	c := &Composite{}

	for i := range routes {
		rc := routes[i]
		if rc.Dynamic {
			dr := NewDynamic(rc)
			c.routes = append(c.routes, routeEntry{
				host:       rc.Host,
				pathPrefix: rc.PathPrefix,
				match:      dr.Resolve,
			})
			continue
		}

		u, err := url.Parse(rc.Upstream)
		if err != nil {
			return nil, fmt.Errorf("route %q: %w", rc.Name, err)
		}
		key := breakerKeyFromURL(u)
		target := &Target{
			RouteName:  rc.Name,
			Upstream:   u,
			IsWS:       rc.IsWebSocket(),
			BreakerKey: key,
			StripPath:  rc.StripPath,
		}
		rt := staticRoute{cfg: rc, target: target}
		c.routes = append(c.routes, routeEntry{
			host:       rc.Host,
			pathPrefix: rc.PathPrefix,
			match: func(req *http.Request) (*Resolved, error) {
				return rt.resolve(req)
			},
		})
	}

	sort.Slice(c.routes, func(i, j int) bool {
		if c.routes[i].host != c.routes[j].host {
			return len(c.routes[i].host) > len(c.routes[j].host)
		}
		return len(c.routes[i].pathPrefix) > len(c.routes[j].pathPrefix)
	})
	return c, nil
}

func (c *Composite) Resolve(req *http.Request) (*Resolved, error) {
	host := requestHost(req)
	for i := range c.routes {
		rt := &c.routes[i]
		if rt.host != "" && !strings.EqualFold(rt.host, host) {
			continue
		}
		base := strings.TrimRight(rt.pathPrefix, "/")
		if req.URL.Path != base && !strings.HasPrefix(req.URL.Path, base+"/") {
			continue
		}
		resolved, err := rt.match(req)
		if err != nil {
			return nil, err
		}
		if resolved != nil {
			return resolved, nil
		}
	}
	return nil, nil
}

func requestHost(req *http.Request) string {
	if req.Host != "" {
		if h, _, err := splitHostPort(req.Host); err == nil {
			return h
		}
		return req.Host
	}
	return req.URL.Hostname()
}

func splitHostPort(hp string) (string, string, error) {
	for i := len(hp) - 1; i >= 0; i-- {
		if hp[i] == ':' {
			return hp[:i], hp[i+1:], nil
		}
		if hp[i] < '0' || hp[i] > '9' {
			break
		}
	}
	return hp, "", fmt.Errorf("no port")
}

func rewriteURL(in *url.URL, upstream *url.URL, prefix string, stripPath string) {
	in.Scheme = upstream.Scheme
	in.Host = upstream.Host

	path := in.Path
	if stripPath != "" {
		path = strings.TrimPrefix(path, stripPath)
		if path == "" {
			path = "/"
		}
	}
	if upstream.Path != "" && upstream.Path != "/" {
		joined := strings.TrimRight(upstream.Path, "/") + "/" + strings.TrimLeft(path, "/")
		in.Path = normalizePath(joined)
	} else {
		in.Path = normalizePath(path)
	}
}

func normalizePath(p string) string {
	if !strings.Contains(p, "//") {
		if p == "" {
			return "/"
		}
		return p
	}
	for strings.Contains(p, "//") {
		p = strings.ReplaceAll(p, "//", "/")
	}
	return p
}

func breakerKeyFromURL(u *url.URL) string {
	return u.Scheme + "://" + u.Host
}
