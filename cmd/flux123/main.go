package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"flux123/internal/config"
	"flux123/internal/core"
	"flux123/internal/db"
	"flux123/internal/logs"
	"flux123/internal/pan123"
	"flux123/internal/tg"
	"flux123/internal/web"
)

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func main() {
	ring := logs.NewRingBuffer(400)
	log.SetOutput(io.MultiWriter(os.Stderr, ring))

	dataDir := envOr("DATA_DIR", "/data")
	host := envOr("HOST", "0.0.0.0")
	port := envOr("PORT", "8080")

	database, err := db.Open(filepath.Join(dataDir, "flux123.db"))
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer database.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := config.NewSettings(database)
	if err := cfg.Load(ctx); err != nil {
		log.Fatalf("load settings: %v", err)
	}

	pan := pan123.NewClient()
	auth := pan123.NewAuthClient()

	ingestCb := func(c context.Context, sourceID int64, posts []tg.Post, via string, realtime bool) (tg.IngestSummary, error) {
		conv := make([]core.ChannelPost, len(posts))
		for i, p := range posts {
			conv[i] = core.ChannelPost{MsgID: p.MsgID, Text: p.Text, Links: p.Links, DateTS: p.DateTS}
		}
		res, err := core.IngestPosts(c, database, cfg, sourceID, conv, via, realtime)
		return tg.IngestSummary{Messages: res.Messages, New: res.New, Enqueued: res.Enqueued}, err
	}
	watermarkCb := func(c context.Context, sourceID int64, msgID int) error {
		return core.AdvanceWatermark(c, database, sourceID, msgID)
	}

	tgSvc := tg.NewService(database, cfg, dataDir, ingestCb, watermarkCb)
	tgSvc.Start(ctx)
	defer tgSvc.Stop()

	dispatcher := core.NewDispatcher(database, cfg, pan, auth)
	dispatcher.Start(ctx)
	defer dispatcher.Stop()

	srv := web.NewServer(database, cfg, tgSvc, pan, auth, dispatcher, dataDir, ring)
	httpSrv := &http.Server{
		Addr:    host + ":" + port,
		Handler: srv.Handler(),
	}

	go func() {
		log.Printf("Flux123 listening on %s:%s (data=%s)", host, port, dataDir)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
