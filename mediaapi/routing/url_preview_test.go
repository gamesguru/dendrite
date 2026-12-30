// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/mediaapi/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

func TestURLPreviewUserAgent(t *testing.T) {
	want := urlPreviewUserAgent
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, want, r.UserAgent())
	}))
	defer server.Close()

	target, err := url.Parse(server.URL)
	require.NoError(t, err)
	p := &URLPreviewer{client: server.Client(), cfg: &config.MediaAPI{}}
	resp, err := p.get(context.Background(), target)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	want = "WhatsApp/2"
	p.cfg.URLPreview.UserAgent = want
	resp, err = p.get(context.Background(), target)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

func TestURLPreviewAccept(t *testing.T) {
	var got []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("Accept"))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	target, err := url.Parse(server.URL)
	require.NoError(t, err)
	p := &URLPreviewer{client: server.Client(), cfg: &config.MediaAPI{}}
	resp, err := p.get(context.Background(), target)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = p.getImage(context.Background(), target)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, []string{urlPreviewAccept, urlPreviewImageAccept}, got)
}

type failAfterReader struct {
	data []byte
}

func (r *failAfterReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, errors.New("read past image header")
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestImagePixelsExceed(t *testing.T) {
	t.Parallel()
	const maxPixels = int64(50_000_000)
	maxInt := int(^uint(0) >> 1)
	for name, tc := range map[string]struct {
		width, height int
		want          bool
	}{
		"small":                 {width: 640, height: 480},
		"at limit":              {width: 5000, height: 10000},
		"over limit":            {width: 7072, height: 7071, want: true},
		"single huge dimension": {width: 50_000_001, height: 1, want: true},
		"overflowing product": {
			width: maxInt, height: maxInt, want: true,
		},
		"invalid dimensions": {width: 0, height: 100},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, imagePixelsExceed(tc.width, tc.height, maxPixels))
		})
	}
}

func TestURLPreviewRejectsLargeDimensionsBeforeFullRead(t *testing.T) {
	t.Parallel()
	img := testPNGSize(t, 500, 500)
	require.Greater(t, len(img), 128)

	p := &URLPreviewer{cfg: &config.MediaAPI{MaxFileSizeBytes: 1 << 20}}
	p.cfg.URLPreview.MaxImagePixels = 100
	err := p.addImage(
		context.Background(), map[string]any{}, &failAfterReader{data: img[:128]},
		"image/png", asyncAlice,
	)
	require.ErrorContains(t, err, "exceed max_image_pixels")
}

func testPNG(t *testing.T) []byte {
	t.Helper()
	return testPNGSize(t, 3, 2)
}

func testPNGSize(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, width, height))))
	return buf.Bytes()
}

// previewSite serves a few pages for URL preview tests and counts requests.
func previewSite(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	img := testPNG(t)
	largeImg := testPNGSize(t, 100, 100)
	mux := http.NewServeMux()
	mux.HandleFunc("/page", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html><html><head>
<title>Ignored title</title>
<meta property="og:title" content="Open Graph title">
<meta property="og:description" content="A description">
<meta property="og:image" content="/img.png">
<meta property="og:site_name" content="Example">
</head><body><meta property="og:late" content="ignored"></body></html>`))
	})
	mux.HandleFunc("/plain", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><title> Plain title </title><meta name="description" content="Plain description"></head></html>`))
	})
	mux.HandleFunc("/latin1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=iso-8859-1")
		_, _ = w.Write([]byte("<html><head><title>Caf\xe9</title></head></html>"))
	})
	mux.HandleFunc("/broken-image", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="T"><meta property="og:image" content="/missing.png"></head></html>`))
	})
	longQuery := strings.Repeat("a", urlPreviewMaxValue)
	mux.HandleFunc("/long-image-url", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="Long image URL"><meta property="og:image" content="/signed.png?sig=` + longQuery + `&amp;end=1"></head></html>`))
	})
	mux.HandleFunc("/signed.png", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sig") != longQuery || r.URL.Query().Get("end") != "1" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(img)
	})
	mux.HandleFunc("/large-image", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="Large image"><meta property="og:image" content="/large-dim.png"></head></html>`))
	})
	mux.HandleFunc("/large-dim.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(largeImg)
	})
	mux.HandleFunc("/malformed-image", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="Malformed image"><meta property="og:image" content="/malformed.png"></head></html>`))
	})
	mux.HandleFunc("/malformed.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write([]byte("not a png"))
	})
	mux.HandleFunc("/unsupported-image", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="Unsupported image"><meta property="og:image" content="/unsupported.bmp"></head></html>`))
	})
	mux.HandleFunc("/unsupported.bmp", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/bmp")
		_, _ = w.Write([]byte("BM unsupported image data"))
	})
	mux.HandleFunc("/chunked-image", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head><meta property="og:title" content="Chunked image"><meta property="og:image" content="/chunked.png"></head></html>`))
	})
	mux.HandleFunc("/chunked.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		half := len(img) / 2
		_, _ = w.Write(img[:half])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = w.Write(img[half:])
	})
	mux.HandleFunc("/img.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(img)
	})
	mux.HandleFunc("/gone", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

func (e *asyncUploadEnv) previewer(t *testing.T, whitelist, blacklist []string) *URLPreviewer {
	t.Helper()
	e.cfg.MaxFileSizeBytes = 1 << 20
	e.cfg.URLPreview.Enabled = true
	e.cfg.URLPreview.IPRangeWhitelist = whitelist
	e.cfg.URLPreview.IPRangeBlacklist = blacklist
	p, err := NewURLPreviewer(e.cfg, e.db, e.fileStore, e.thumbnails)
	require.NoError(t, err)
	return p
}

func preview(t *testing.T, p *URLPreviewer, target string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/_matrix/client/v1/media/preview_url?url="+url.QueryEscape(target)+"&ts=1", nil)
	res := p.Preview(req, asyncAlice)
	body, err := json.Marshal(res.JSON)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(body, &out))
	return res.Code, out
}

func TestURLPreview(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		e := newAsyncUploadEnv(t, dbType)
		site, hits := previewSite(t)
		p := e.previewer(t, []string{"127.0.0.0/8", "::1/128"}, nil)

		t.Run("open graph", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/page#fragment")
			require.Equal(t, http.StatusOK, code, got)
			assert.Equal(t, "Open Graph title", got["og:title"])
			assert.Equal(t, "A description", got["og:description"])
			assert.Equal(t, "Example", got["og:site_name"])
			assert.NotContains(t, got, "og:late", "only the head is read")
			assert.Equal(t, "image/png", got["og:image:type"])
			assert.EqualValues(t, len(testPNG(t)), got["matrix:image:size"])
			assert.EqualValues(t, 3, got["og:image:width"])
			assert.EqualValues(t, 2, got["og:image:height"])

			mxc, _ := got["og:image"].(string)
			mediaID, ok := strings.CutPrefix(mxc, "mxc://localhost/")
			require.True(t, ok, mxc)
			rec := e.download(types.MediaID(mediaID), "", e.pendingUploads)
			require.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, testPNG(t), rec.Body.Bytes())
		})

		t.Run("cached", func(t *testing.T) {
			before := hits.Load()
			code, got := preview(t, p, site.URL+"/page")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, "Open Graph title", got["og:title"])
			assert.Equal(t, before, hits.Load(), "a cached preview must not fetch again")

			p.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
			defer func() { p.now = time.Now }()
			_, _ = preview(t, p, site.URL+"/page")
			assert.Greater(t, hits.Load(), before, "an expired preview is fetched again")
		})

		t.Run("title and description fallback", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/plain")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, map[string]any{"og:title": "Plain title", "og:description": "Plain description"}, got)
		})

		t.Run("charset", func(t *testing.T) {
			_, got := preview(t, p, site.URL+"/latin1")
			assert.Equal(t, "Café", got["og:title"])
		})

		t.Run("image", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/img.png")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, "image/png", got["og:image:type"])
			assert.Contains(t, got["og:image"], "mxc://localhost/")
		})

		t.Run("missing page image", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/broken-image")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, map[string]any{"og:title": "T"}, got)
		})

		t.Run("long image URL", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/long-image-url")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, "Long image URL", got["og:title"])
			assert.Contains(t, got["og:image"], "mxc://localhost/")
			assert.EqualValues(t, len(testPNG(t)), got["matrix:image:size"])
		})

		t.Run("pixel limit rejects image", func(t *testing.T) {
			old := p.cfg.URLPreview.MaxImagePixels
			p.cfg.URLPreview.MaxImagePixels = 100
			defer func() { p.cfg.URLPreview.MaxImagePixels = old }()
			code, got := preview(t, p, site.URL+"/large-image")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, map[string]any{"og:title": "Large image"}, got)
		})

		t.Run("malformed and unsupported images are stored without dimensions", func(t *testing.T) {
			for _, tc := range []struct {
				path      string
				title     string
				mediaType string
			}{
				{path: "/malformed-image", title: "Malformed image", mediaType: "image/png"},
				{path: "/unsupported-image", title: "Unsupported image", mediaType: "image/bmp"},
			} {
				t.Run(tc.title, func(t *testing.T) {
					code, got := preview(t, p, site.URL+tc.path)
					require.Equal(t, http.StatusOK, code)
					assert.Equal(t, tc.title, got["og:title"])
					assert.Equal(t, tc.mediaType, got["og:image:type"])
					mxc, _ := got["og:image"].(string)
					assert.True(t, strings.HasPrefix(mxc, "mxc://localhost/"), mxc)
					assert.NotContains(t, got, "og:image:width")
					assert.NotContains(t, got, "og:image:height")
				})
			}
		})

		t.Run("streaming size limit rejects chunked image", func(t *testing.T) {
			old := p.cfg.MaxFileSizeBytes
			p.cfg.MaxFileSizeBytes = 10
			defer func() { p.cfg.MaxFileSizeBytes = old }()
			code, got := preview(t, p, site.URL+"/chunked-image")
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, map[string]any{"og:title": "Chunked image"}, got)
		})

		t.Run("error status", func(t *testing.T) {
			code, got := preview(t, p, site.URL+"/gone")
			assert.Equal(t, http.StatusBadGateway, code, got)
		})

		t.Run("invalid URLs", func(t *testing.T) {
			for _, target := range []string{"ftp://example.org/", "/relative", "mailto:a@example.org"} {
				code, got := preview(t, p, target)
				assert.Equal(t, http.StatusBadRequest, code, target)
				assert.Equal(t, string(spec.ErrorInvalidParam), got["errcode"], target)
			}
			res := p.Preview(httptest.NewRequest(http.MethodGet, "/_matrix/client/v1/media/preview_url", nil), asyncAlice)
			assert.Equal(t, http.StatusBadRequest, res.Code)
		})
	})
}

// TestURLPreviewBlockedAddresses refuses loopback by default, and when a
// blacklist entry covers a whitelisted range.
func TestURLPreviewBlockedAddresses(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		site, hits := previewSite(t)
		for name, lists := range map[string][2][]string{
			"default":                   {nil, nil},
			"blacklist beats whitelist": {{"127.0.0.0/8", "::1/128"}, {"127.0.0.1/32", "::1/128"}},
		} {
			t.Run(name, func(t *testing.T) {
				p := newAsyncUploadEnv(t, dbType).previewer(t, lists[0], lists[1])
				code, got := preview(t, p, site.URL+"/page")
				assert.Equal(t, http.StatusForbidden, code, got)
				assert.Equal(t, string(spec.ErrorForbidden), got["errcode"])
			})
		}
		assert.Zero(t, hits.Load(), "blocked addresses must never be contacted")
	})
}

func TestURLPreviewImageContentLength(t *testing.T) {
	t.Parallel()
	p := &URLPreviewer{cfg: &config.MediaAPI{MaxFileSizeBytes: 100}}
	for _, tc := range []struct {
		length int64
		want   bool
	}{
		{length: -1},
		{length: 0},
		{length: 50},
		{length: 100},
		{length: 101, want: true},
	} {
		err := p.checkImageContentLength(&http.Response{ContentLength: tc.length})
		if tc.want {
			require.ErrorContains(t, err, "Content-Length 101 exceeds 100 bytes")
		} else {
			require.NoError(t, err)
		}
	}

	p.cfg.MaxFileSizeBytes = 0
	err := p.checkImageContentLength(&http.Response{ContentLength: int64(config.DefaultMaxFileSizeBytes) + 1})
	require.ErrorContains(t, err, "exceeds")
}

func TestURLPreviewAddressAllowed(t *testing.T) {
	t.Parallel()
	blacklist := []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}
	whitelist := []netip.Prefix{netip.MustParsePrefix("10.1.0.0/16")}
	for addr, want := range map[string]bool{
		"8.8.8.8":         true,
		"203.0.113.7":     false,
		"10.1.2.3":        true,
		"10.2.0.1":        false,
		"127.0.0.1":       false,
		"169.254.169.254": false,
		"100.64.0.1":      false,
		"::ffff:10.1.2.3": true,
		"fd00::1":         false,
		"2001:4860::8888": true,
	} {
		assert.Equal(t, want, urlPreviewAddressAllowed(netip.MustParseAddr(addr), blacklist, whitelist), addr)
	}
}

func TestParseOpenGraphTruncates(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("é", urlPreviewMaxValue)
	og := parseOpenGraph(strings.NewReader(`<head><meta property="og:title" content="` + long + `"></head>`))
	title := og["og:title"]
	assert.True(t, strings.HasSuffix(title, "…"))
	assert.LessOrEqual(t, len(title), urlPreviewMaxValue+len("…"))
	assert.True(t, strings.HasPrefix(long, strings.TrimSuffix(title, "…")), "cut at a rune boundary")
}

func TestParseOpenGraphRedditTitle(t *testing.T) {
	t.Parallel()
	const generic = `<head><title>Update to Our Content Policy : r/announcements</title><meta property="og:title" content="From the announcements community on Reddit"></head>`
	for name, tc := range map[string]struct {
		host      string
		page      string
		wantTitle string
		wantDesc  string
	}{
		"generic reddit title": {
			host:      "www.reddit.com",
			page:      generic,
			wantTitle: "Update to Our Content Policy : r/announcements",
		},
		"old reddit generic title": {
			host:      "old.reddit.com",
			page:      generic,
			wantTitle: "Update to Our Content Policy : r/announcements",
		},
		"community title with post title is kept": {
			host:      "www.reddit.com",
			page:      `<head><title>Post title : r/linux</title><meta property="og:title" content="From the linux community on Reddit: Post title"></head>`,
			wantTitle: "From the linux community on Reddit: Post title",
		},
		"profile title": {
			host:      "www.reddit.com",
			page:      `<head><title>Profile post : r/u_bob</title><meta property="og:title" content="From bob's profile on Reddit"></head>`,
			wantTitle: "Profile post : r/u_bob",
		},
		"profile title with post title is kept": {
			host:      "www.reddit.com",
			page:      `<head><title>Profile post : r/u_bob</title><meta property="og:title" content="From bob's profile on Reddit: Profile post"></head>`,
			wantTitle: "From bob's profile on Reddit: Profile post",
		},
		"subreddit index is unchanged": {
			host: "www.reddit.com",
			page: `<head><title>Linux, GNU/Linux, free software... : r/linux</title>
<meta property="og:title" content="r/linux">
<meta property="og:description" content="Welcome to /r/Linux!"></head>`,
			wantTitle: "r/linux",
			wantDesc:  "Welcome to /r/Linux!",
		},
		"generic html title does not replace og title": {
			host:      "www.reddit.com",
			page:      `<head><title>Reddit - Dive into anything</title><meta property="og:title" content="From the announcements community on Reddit"></head>`,
			wantTitle: "From the announcements community on Reddit",
		},
		"empty html title keeps og title": {
			host:      "www.reddit.com",
			page:      `<head><title></title><meta property="og:title" content="From the announcements community on Reddit"></head>`,
			wantTitle: "From the announcements community on Reddit",
		},
		"generic description uses meta description": {
			host: "www.reddit.com",
			page: `<head><title>Post title : r/linux</title>
<meta property="og:title" content="From the linux community on Reddit">
<meta property="og:description" content="Explore this post and more from the linux community">
<meta name="description" content="A real post excerpt"></head>`,
			wantTitle: "Post title : r/linux",
			wantDesc:  "A real post excerpt",
		},
		"generic description is removed without replacement": {
			host: "www.reddit.com",
			page: `<head><title>Post title : r/linux</title>
<meta property="og:title" content="From the linux community on Reddit">
<meta property="og:description" content="Explore this post and more from the linux community"></head>`,
			wantTitle: "Post title : r/linux",
		},
		"other site keeps generic metadata": {
			host:      "example.com",
			page:      `<head><title>Title</title><meta property="og:title" content="From the announcements community on Reddit"><meta property="og:description" content="Explore this post and more from the announcements community"></head>`,
			wantTitle: "From the announcements community on Reddit",
			wantDesc:  "Explore this post and more from the announcements community",
		},
		"lookalike host keeps generic title": {
			host:      "notreddit.com",
			page:      generic,
			wantTitle: "From the announcements community on Reddit",
		},
	} {
		t.Run(name, func(t *testing.T) {
			og := parseOpenGraphForHost(strings.NewReader(tc.page), tc.host)
			assert.Equal(t, tc.wantTitle, og["og:title"])
			assert.Equal(t, tc.wantDesc, og["og:description"])
		})
	}
}
