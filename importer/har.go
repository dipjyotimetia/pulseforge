package importer

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type harFile struct {
	Log struct {
		Entries []harEntry `json:"entries"`
	} `json:"log"`
}

type harEntry struct {
	StartedDateTime string `json:"startedDateTime"`
	ResourceType    string `json:"_resourceType"`
	Request         struct {
		Method   string                         `json:"method"`
		URL      string                         `json:"url"`
		Headers  []struct{ Name, Value string } `json:"headers"`
		PostData *struct {
			MimeType string `json:"mimeType"`
			Text     string `json:"text"`
		} `json:"postData"`
	} `json:"request"`
	Response struct {
		Content struct {
			MimeType string `json:"mimeType"`
		} `json:"content"`
	} `json:"response"`
}

// HAROptions tunes HAR import.
type HAROptions struct {
	// IncludeAssets keeps images, stylesheets, fonts, media and scripts.
	// By default only document, XHR/fetch and other API calls are kept.
	IncludeAssets bool
	// KeepPauses inserts the recorded gap between requests as a pause step,
	// capped at 10s.
	KeepPauses bool
}

// headers a HAR records that the HTTP client sets itself, or that would pin
// one browser session.
var harSkipHeaders = map[string]bool{
	"host": true, "content-length": true, "connection": true, "accept-encoding": true,
	"cookie": true, "keep-alive": true, "transfer-encoding": true, "upgrade": true,
	"te": true, "trailer": true, "proxy-connection": true,
}

var assetTypes = map[string]bool{"image": true, "stylesheet": true, "font": true, "media": true, "script": true, "manifest": true, "ping": true}

// HAR converts a browser HAR capture into one scenario that replays its
// requests in order, with method, headers and body.
func HAR(text string, opts HAROptions) (string, error) {
	var f harFile
	if err := json.Unmarshal([]byte(text), &f); err != nil {
		return "", fmt.Errorf("har: %w", err)
	}
	sc := Scenario{Name: "har"}
	doc := Doc{Name: "har-import"}
	skipped := 0
	var prev time.Time
	for _, e := range f.Log.Entries {
		u := e.Request.URL
		if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			skipped++
			continue
		}
		if !opts.IncludeAssets && isAsset(e) {
			skipped++
			continue
		}
		r := Request{Method: strings.ToUpper(e.Request.Method), URL: u}
		for _, h := range e.Request.Headers {
			name := strings.TrimSpace(h.Name)
			if name == "" || strings.HasPrefix(name, ":") || harSkipHeaders[strings.ToLower(name)] {
				continue
			}
			r.Headers = append(r.Headers, [2]string{name, h.Value})
		}
		if e.Request.PostData != nil {
			r.Body = e.Request.PostData.Text
		}
		if at, err := time.Parse(time.RFC3339Nano, e.StartedDateTime); err == nil {
			if opts.KeepPauses && !prev.IsZero() && len(sc.Requests) > 0 {
				gap := at.Sub(prev).Round(time.Millisecond)
				if gap > 10*time.Second {
					gap = 10 * time.Second
				}
				if gap > 0 {
					sc.Requests[len(sc.Requests)-1].After = gap
				}
			}
			prev = at
		}
		sc.Requests = append(sc.Requests, r)
	}
	if len(sc.Requests) == 0 {
		return "", fmt.Errorf("har: no HTTP requests to import")
	}
	if skipped > 0 {
		doc.Notes = append(doc.Notes, fmt.Sprintf("Imported from HAR: %d requests kept, %d skipped (static assets or non-HTTP). Pass --include-assets to keep assets.", len(sc.Requests), skipped))
	}
	doc.Notes = append(doc.Notes, "Review recorded headers: auth tokens and session ids are copied as-is.")
	doc.Scenarios = []Scenario{sc}
	return doc.YAML(), nil
}

func isAsset(e harEntry) bool {
	if t := strings.ToLower(e.ResourceType); t != "" {
		return assetTypes[t]
	}
	mt := strings.ToLower(e.Response.Content.MimeType)
	for _, p := range []string{"image/", "font/", "text/css", "audio/", "video/", "application/javascript", "text/javascript"} {
		if strings.HasPrefix(mt, p) {
			return true
		}
	}
	return false
}
