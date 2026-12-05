package tg

import "testing"

func TestParseMessage(t *testing.T) {
	sample := `[LoliHouse] 某科学的番剧 / Bangumi - 12 [WebRip 1080p HEVC-10bit AAC][简繁内封字幕]

📺 番组： #某科学的番剧
👤 发布组: #LoliHouse
📅 发布时间： 2026-12-04 22:18:00
📦 大小：955.6MB
🔑 Hash：32C79D82AB620D0FD26AF5B768C7F3FB216066AB

🧲 磁力链接：
magnet:?tr=http://tracker.example&xt=urn%3Abtih%3A32C79D82AB620D0FD26AF5B768C7F3FB216066AB`

	got := ParseMessage(sample, []string{"https://mikanani.me/Home/Episode/32c79d82ab620d0fd26af5b768c7f3fb216066ab"})
	if len(got) != 1 {
		t.Fatalf("expected 1 magnet, got %d", len(got))
	}
	m := got[0]
	if m.InfoHash != "32c79d82ab620d0fd26af5b768c7f3fb216066ab" {
		t.Fatalf("unexpected info_hash: %s", m.InfoHash)
	}
	if m.Bangumi != "某科学的番剧" || m.Subgroup != "LoliHouse" {
		t.Fatalf("unexpected metadata: bangumi=%q subgroup=%q", m.Bangumi, m.Subgroup)
	}
	if m.SizeBytes <= 955000000 {
		t.Fatalf("unexpected size: %d", m.SizeBytes)
	}
}
