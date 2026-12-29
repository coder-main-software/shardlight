package crawler

import (
	"html"
	"net/url"
	"regexp"
	"strings"
)

// A lightweight HTML extractor for titles, text and links; not a full HTML5 parser.
// Consider golang.org/x/net/html for production use.
var (
	reDrop  = regexp.MustCompile(`(?is)<!--.*?-->|<script\b.*?</script\s*>|<style\b.*?</style\s*>|<noscript\b.*?</noscript\s*>|<svg\b.*?</svg\s*>`)
	reTitle = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title\s*>`)
	reLink  = regexp.MustCompile(`(?is)<a\b[^>]*?\shref\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+))`)
	reTag   = regexp.MustCompile(`(?s)<[^>]*>`)
)

func extract(base *url.URL, doc string) (title, text string, links []string) {
	doc = reDrop.ReplaceAllString(doc, " ")
	if m := reTitle.FindStringSubmatch(doc); m != nil {
		title = clean(m[1])
		doc = strings.Replace(doc, m[0], " ", 1)
	}
	seen := map[string]bool{}
	for _, m := range reLink.FindAllStringSubmatch(doc, -1) {
		u, err := base.Parse(strings.TrimSpace(html.UnescapeString(m[1] + m[2] + m[3])))
		if err != nil {
			continue
		}
		if s, ok := canonical(u); ok && !seen[s] {
			seen[s] = true
			links = append(links, s)
		}
	}
	return title, clean(reTag.ReplaceAllString(doc, " ")), links
}

func clean(s string) string { return strings.Join(strings.Fields(html.UnescapeString(s)), " ") }

// canonical normalizes URLs so a page is not fetched twice.
func canonical(u *url.URL) (string, bool) {
	c := *u
	c.Scheme, c.Host = strings.ToLower(c.Scheme), strings.ToLower(c.Host)
	if (c.Scheme != "http" && c.Scheme != "https") || c.Host == "" {
		return "", false
	}
	c.Fragment, c.RawFragment, c.User = "", "", nil
	if c.Path == "" {
		c.Path = "/"
	}
	return c.String(), true
}
