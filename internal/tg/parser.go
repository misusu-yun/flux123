package tg

import (
	"regexp"
	"strings"

	"flux123/internal/util"
)

var (
	magnetRe     = regexp.MustCompile(`(?i)magnet:\?[^\s<>"']+`)
	btihRe       = regexp.MustCompile(`(?i)xt=urn(?:%3A|:)btih(?:%3A|:)([a-z0-9]{32,40})`)
	urlRe        = regexp.MustCompile(`(?i)https?://[^\s<>"']+`)
	torrentURLRe = regexp.MustCompile(`(?i)\.torrent(?:$|[?"])|/Download/`)
	mikanURLRe   = regexp.MustCompile(`(?i)/Home/Episode/`)
	htmlTagRe    = regexp.MustCompile(`</?(?:code|b|i)>`)
)

type ParsedMagnet struct {
	Magnet      string
	InfoHash    string
	Title       string
	Bangumi     string
	Subgroup    string
	ReleaseTime string
	SizeBytes   int64
	TorrentURL  string
	MikanURL    string
}

func extractField(text, label string) string {
	re := regexp.MustCompile(label + `\s*[:：]\s*#?\s*([^\n]+)`)
	m := re.FindStringSubmatch(text)
	if len(m) < 2 {
		return ""
	}
	v := htmlTagRe.ReplaceAllString(m[1], "")
	v = strings.TrimSpace(v)
	v = strings.TrimRight(v, "，,。;；")
	return v
}

func ExtractMagnets(text string) [][2]string {
	var out [][2]string
	seen := make(map[string]bool)
	for _, raw := range magnetRe.FindAllString(text, -1) {
		m := btihRe.FindStringSubmatch(raw)
		if len(m) < 2 {
			continue
		}
		hash := util.NormalizeInfoHash(m[1])
		if hash == "" || seen[hash] {
			continue
		}
		seen[hash] = true
		cleaned := strings.TrimRight(raw, ".,;，。；)）")
		out = append(out, [2]string{cleaned, hash})
	}
	return out
}

func ParseMessage(text string, links []string) []ParsedMagnet {
	found := ExtractMagnets(text)
	if len(found) == 0 {
		return nil
	}
	var title string
	for _, line := range strings.Split(text, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			title = t
			break
		}
	}
	if title == "" {
		title = found[0][0]
	}
	bangumi := extractField(text, "番组")
	subgroup := extractField(text, "发布组")
	releaseTime := extractField(text, "发布时间")
	sizeBytes := util.ParseSize(extractField(text, "大小"))

	var urls []string
	for _, u := range links {
		if strings.HasPrefix(u, "http") {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		urls = urlRe.FindAllString(text, -1)
	}

	var torrentURL, mikanURL string
	for _, u := range urls {
		if mikanURL == "" && mikanURLRe.MatchString(u) {
			mikanURL = u
		} else if torrentURL == "" && torrentURLRe.MatchString(u) && !mikanURLRe.MatchString(u) {
			torrentURL = u
		}
	}

	out := make([]ParsedMagnet, 0, len(found))
	for _, pair := range found {
		mURL := mikanURL
		if mURL == "" {
			mURL = "https://mikanani.me/Home/Episode/" + pair[1]
		}
		out = append(out, ParsedMagnet{
			Magnet:      pair[0],
			InfoHash:    pair[1],
			Title:       title,
			Bangumi:     bangumi,
			Subgroup:    subgroup,
			ReleaseTime: releaseTime,
			SizeBytes:   sizeBytes,
			TorrentURL:  torrentURL,
			MikanURL:    mURL,
		})
	}
	return out
}
