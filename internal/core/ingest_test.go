package core

import (
	"context"
	"path/filepath"
	"testing"

	"flux123/internal/config"
	"flux123/internal/db"
)

func TestIngestDedupAndAutoQueue(t *testing.T) {
	d, err := db.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ctx := context.Background()
	cfg := config.NewSettings(d)
	_ = cfg.Load(ctx)

	_, err = d.Exec(ctx, `INSERT INTO sources (id, peer_type, peer_id, title, enabled, auto_download) VALUES (1, 'channel', 100, 'Mikan', 1, 1)`)
	if err != nil {
		t.Fatal(err)
	}

	post := ChannelPost{
		MsgID: 10,
		Text:  "Test Title\n📦 大小：1.5GB\nmagnet:?xt=urn:btih:2b7039b5afd15d4b8d88af1a2ccbca1e5c9bef18",
	}
	res, err := IngestPosts(ctx, d, cfg, 1, []ChannelPost{post}, "live", true)
	if err != nil {
		t.Fatal(err)
	}
	if res.New != 1 || res.Enqueued != 1 {
		t.Fatalf("unexpected ingest result: %+v", res)
	}

	// 重复推送同一 hash 不重复入库
	res2, err := IngestPosts(ctx, d, cfg, 1, []ChannelPost{{MsgID: 11, Text: post.Text}}, "live", true)
	if err != nil {
		t.Fatal(err)
	}
	if res2.New != 0 || res2.Dup != 1 {
		t.Fatalf("expected dup=1, got %+v", res2)
	}
}
