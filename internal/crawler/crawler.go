// Package crawler is a concurrent crawler that honors robots.txt.
package crawler

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Config struct {
	Seeds       []string
	MaxPages    int
	MaxDepth    int
	Workers     int
	Delay       time.Duration // minimum interval between requests to one host
	FollowHosts bool          // when false, stay on the seed hosts
	UserAgent   string
	// AllowPrivate permits loopback and private addresses. It is off by default
	// so that a malicious page cannot steer the crawler into internal services.
	AllowPrivate bool
}

type Page struct {
	URL, Title, Text string
	Links            []string
}

const maxPageBytes = 2 << 20

type robotsEntry struct {
	once  sync.Once
	rules []robotsRule
}

type robotsRule struct {
	path  string
	allow bool
}

type crawler struct {
	cfg     Config
	client  *http.Client
	allowed map[string]bool

	mu     sync.Mutex
	nextAt map[string]time.Time
	robots map[string]*robotsEntry
}

type job struct {
	url   string
	depth int
}

type result struct {
	job  job
	page *Page
	err  error
}

// Crawl performs a breadth-first crawl from the seeds.
func Crawl(ctx context.Context, cfg Config) ([]*Page, error) {
	cfg.MaxPages = max(cfg.MaxPages, 1)
	cfg.Workers = max(cfg.Workers, 1)
	if cfg.UserAgent == "" {
		cfg.UserAgent = "shardlight-bot/1.0"
	}
	c := &crawler{cfg: cfg, allowed: map[string]bool{}, nextAt: map[string]time.Time{},
		robots: map[string]*robotsEntry{}}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	if !cfg.AllowPrivate {
		// Control runs after DNS resolution, which also defeats DNS rebinding.
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			addr, err := netip.ParseAddrPort(address)
			if err != nil || !publicAddr(addr.Addr()) {
				return fmt.Errorf("refusing non-public address %s", address)
			}
			return nil
		}
	}
	transport := &http.Transport{DialContext: dialer.DialContext, TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConnsPerHost: 2}
	defer transport.CloseIdleConnections()
	c.client = &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return errors.New("too many redirects")
		}
		if !c.inScope(r.URL) {
			return errors.New("redirect leaves the crawl scope")
		}
		return nil
	}}
	var queue []job
	seen := map[string]bool{}
	for _, seed := range cfg.Seeds {
		u, err := url.Parse(seed)
		if err != nil {
			return nil, fmt.Errorf("seed %q: %w", seed, err)
		}
		s, ok := canonical(u)
		if !ok {
			return nil, fmt.Errorf("seed must be an http(s) URL: %q", seed)
		}
		c.allowed[strings.ToLower(u.Host)] = true
		queue, seen[s] = append(queue, job{s, 0}), true
	}

	// The scheduler owns queue/seen; workers only fetch, so no locking is needed.
	jobs, results := make(chan job), make(chan result)
	var wg sync.WaitGroup
	for range cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				p, err := c.fetch(ctx, j.url)
				results <- result{j, p, err}
			}
		}()
	}
	var pages []*Page
	stored := map[string]bool{}
	inflight := 0
	for {
		var send chan job
		var next job
		if len(queue) > 0 && len(pages)+inflight < cfg.MaxPages && ctx.Err() == nil {
			send, next = jobs, queue[0]
		}
		if send == nil && inflight == 0 {
			break
		}
		select {
		case send <- next:
			queue = queue[1:]
			inflight++
		case r := <-results:
			inflight--
			if r.err != nil {
				log.Printf("fetch %s failed: %v", r.job.url, r.err)
				continue
			}
			if r.page == nil || stored[r.page.URL] {
				continue
			}
			stored[r.page.URL], seen[r.page.URL] = true, true
			pages = append(pages, r.page)
			if r.job.depth >= cfg.MaxDepth {
				continue
			}
			for _, l := range r.page.Links {
				u, err := url.Parse(l)
				if err == nil && !seen[l] && c.inScope(u) && len(seen) < cfg.MaxPages*20 {
					seen[l] = true
					queue = append(queue, job{l, r.job.depth + 1})
				}
			}
		}
	}
	close(jobs)
	wg.Wait()
	return pages, ctx.Err()
}

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

func publicAddr(a netip.Addr) bool {
	a = a.Unmap()
	return a.IsGlobalUnicast() && !a.IsPrivate() && !a.IsLoopback() && !a.IsLinkLocalUnicast() && !cgnat.Contains(a)
}

func (c *crawler) inScope(u *url.URL) bool {
	return (u.Scheme == "http" || u.Scheme == "https") &&
		(c.cfg.FollowHosts || c.allowed[strings.ToLower(u.Host)])
}

// wait reserves a send slot for the host.
func (c *crawler) wait(ctx context.Context, host string) error {
	c.mu.Lock()
	at := c.nextAt[host]
	if now := time.Now(); at.Before(now) {
		at = now
	}
	c.nextAt[host] = at.Add(c.cfg.Delay)
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(at)):
		return nil
	}
}

func (c *crawler) get(ctx context.Context, u string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", c.cfg.UserAgent)
	return c.client.Do(req)
}

// permitted applies "User-agent: *" rules by longest prefix (no wildcard support).
func (c *crawler) permitted(ctx context.Context, u *url.URL) bool {
	key := u.Scheme + "://" + u.Host
	c.mu.Lock()
	e := c.robots[key]
	if e == nil {
		e = &robotsEntry{}
		c.robots[key] = e
	}
	c.mu.Unlock()
	e.once.Do(func() {
		res, err := c.get(ctx, key+"/robots.txt")
		if err == nil && res.StatusCode >= 500 {
			res.Body.Close()
			err = fmt.Errorf("status %d", res.StatusCode)
		}
		if err != nil {
			log.Printf("skipping %s: cannot check robots.txt: %v", key, err)
			e.rules = []robotsRule{{"/", false}} // be conservative
			return
		}
		defer res.Body.Close()
		if res.StatusCode == http.StatusOK {
			e.rules = parseRobots(io.LimitReader(res.Body, 512<<10))
		}
	})
	path, best, allow := u.EscapedPath(), -1, true
	for _, r := range e.rules {
		if strings.HasPrefix(path, r.path) && (len(r.path) > best || (len(r.path) == best && r.allow)) {
			best, allow = len(r.path), r.allow
		}
	}
	return allow
}

func parseRobots(r io.Reader) []robotsRule {
	var rules []robotsRule
	applies, inAgents := false, false
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line, _, _ := strings.Cut(sc.Text(), "#")
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		k, v = strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v)
		if k == "user-agent" {
			if !inAgents {
				applies = false
			}
			applies, inAgents = applies || v == "*", true
			continue
		}
		inAgents = false
		if applies && v != "" && (k == "allow" || k == "disallow") {
			rules = append(rules, robotsRule{v, k == "allow"})
		}
	}
	return rules
}

// fetch returns (nil, nil) when a page is deliberately skipped.
func (c *crawler) fetch(ctx context.Context, raw string) (*Page, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if !c.permitted(ctx, u) {
		return nil, nil
	}
	if err := c.wait(ctx, u.Host); err != nil {
		return nil, err
	}
	res, err := c.get(ctx, raw)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(res.Header.Get("Content-Type"), "text/html") {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxPageBytes))
	if err != nil {
		return nil, err
	}
	final, ok := canonical(res.Request.URL)
	if !ok {
		return nil, nil
	}
	// Only UTF-8 pages are supported; invalid bytes are replaced.
	title, text, links := extract(res.Request.URL, strings.ToValidUTF8(string(body), "\uFFFD"))
	return &Page{URL: final, Title: title, Text: text, Links: links}, nil
}
