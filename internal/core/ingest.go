package core

import (
	"context"
	"database/sql"
	"fmt"
	"sort"

	"flux123/internal/config"
	"flux123/internal/db"
	"flux123/internal/tg"
	"flux123/internal/util"
)

const (
	StateNew         = "new"
	StateQueued      = "queued"
	StateSlowWait    = "slow_wait"
	StateSubmitting  = "submitting"
	StateDownloading = "downloading"
	StateDone        = "done"
	StateFailed      = "failed"
	StateCancelled   = "cancelled"
	StateRemoved     = "removed"
	StateIgnored     = "ignored"
)

type ChannelPost struct {
	MsgID  int
	Text   string
	Links  []string
	DateTS int64
}

type IngestResult struct {
	Messages int
	Magnets  int
	New      int
	Dup      int
	Enqueued int
	MaxMsgID int
}

func IngestPosts(ctx context.Context, d *db.Database, cfg *config.Settings, sourceID int64, posts []ChannelPost, via string, realtime bool) (IngestResult, error) {
	var res IngestResult
	if len(posts) == 0 {
		return res, nil
	}
	sorted := append([]ChannelPost(nil), posts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].MsgID < sorted[j].MsgID })

	var sourceAuto bool
	if realtime {
		var autoInt int
		err := d.SQL.QueryRowContext(ctx, `SELECT auto_download FROM sources WHERE id = ?`, sourceID).Scan(&autoInt)
		sourceAuto = err == nil && autoInt == 1
	}
	auto := realtime && cfg.GetBool("realtime_auto_download") && sourceAuto
	ts := util.Now()

	err := d.WithTx(ctx, func(tx *sql.Tx) error {
		for _, post := range sorted {
			parsed := tg.ParseMessage(post.Text, post.Links)
			kind := "non_magnet"
			if len(parsed) > 0 {
				kind = "magnet"
			}
			var prevKind string
			err := tx.QueryRowContext(ctx,
				`SELECT kind FROM messages WHERE source_id = ? AND msg_id = ?`, sourceID, post.MsgID,
			).Scan(&prevKind)
			if err == sql.ErrNoRows {
				_, err = tx.ExecContext(ctx,
					`INSERT INTO messages (source_id, msg_id, kind, magnet_count, magnets_new, msg_date, snippet, discovered_via, created_at, updated_at)
					 VALUES (?, ?, ?, 0, 0, ?, ?, ?, ?, ?)`,
					sourceID, post.MsgID, kind, post.DateTS, util.TruncateRunes(post.Text, 200), via, ts, ts,
				)
				if err != nil {
					return err
				}
			} else if err != nil {
				return err
			} else if prevKind != kind {
				_, err = tx.ExecContext(ctx,
					`UPDATE messages SET kind = ?, magnets_new = 0, discovered_via = ?, snippet = ?, updated_at = ? WHERE source_id = ? AND msg_id = ?`,
					kind, via, util.TruncateRunes(post.Text, 200), ts, sourceID, post.MsgID,
				)
				if err != nil {
					return err
				}
			}

			res.Messages++
			if post.MsgID > res.MaxMsgID {
				res.MaxMsgID = post.MsgID
			}

			newInMsg := 0
			for _, pm := range parsed {
				res.Magnets++
				var existingID int64
				var existingState string
				err := tx.QueryRowContext(ctx,
					`SELECT id, state FROM magnets WHERE info_hash = ?`, pm.InfoHash,
				).Scan(&existingID, &existingState)
				if err == sql.ErrNoRows {
					state := StateNew
					origin := "scan"
					prio := 1
					var enqAt int64
					if realtime {
						origin = "realtime"
						prio = 0
					}
					if auto {
						state = StateQueued
						enqAt = ts
					}
					r, err := tx.ExecContext(ctx,
						`INSERT INTO magnets (info_hash, source_id, msg_id, msg_date, title, bangumi, subgroup, release_time,
						 size_bytes, magnet, torrent_url, mikan_url, raw_text, origin, state, priority, enqueued_at, created_at, updated_at)
						 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
						pm.InfoHash, sourceID, post.MsgID, post.DateTS, pm.Title, pm.Bangumi, pm.Subgroup, pm.ReleaseTime,
						pm.SizeBytes, pm.Magnet, pm.TorrentURL, pm.MikanURL, util.TruncateRunes(post.Text, 2000),
						origin, state, prio, enqAt, ts, ts,
					)
					if err != nil {
						return err
					}
					magID, _ := r.LastInsertId()
					res.New++
					newInMsg++
					if auto {
						res.Enqueued++
					}
					if realtime {
						note := "入库"
						if auto {
							note = "入库并自动入队"
						}
						_, _ = tx.ExecContext(ctx,
							`INSERT INTO events (ts, level, kind, source_id, pan_account_id, magnet_id, message) VALUES (?, 'info', 'magnet', ?, 0, ?, ?)`,
							ts, sourceID, magID, fmt.Sprintf("%s：%s", note, util.TruncateRunes(pm.Title, 80)),
						)
					}
					continue
				} else if err != nil {
					return err
				}

				res.Dup++
				if auto && existingState == StateNew {
					if _, err := tx.ExecContext(ctx,
						`UPDATE magnets SET state = ?, priority = 0, enqueued_at = ?, updated_at = ? WHERE id = ?`,
						StateQueued, ts, ts, existingID,
					); err != nil {
						return err
					}
					_, _ = tx.ExecContext(ctx,
						`INSERT INTO events (ts, level, kind, source_id, pan_account_id, magnet_id, message) VALUES (?, 'info', 'magnet', ?, 0, ?, ?)`,
						ts, sourceID, existingID, fmt.Sprintf("实时重复推送，已自动入队：%s", util.TruncateRunes(pm.Title, 80)),
					)
					res.Enqueued++
				}
			}

			if _, err := tx.ExecContext(ctx,
				`UPDATE messages SET magnet_count = ?, magnets_new = magnets_new + ?, updated_at = ? WHERE source_id = ? AND msg_id = ?`,
				len(parsed), newInMsg, ts, sourceID, post.MsgID,
			); err != nil {
				return err
			}
		}

		if realtime && res.MaxMsgID > 0 {
			if _, err := tx.ExecContext(ctx,
				`UPDATE sources SET last_seen_msg_id = MAX(last_seen_msg_id, ?), updated_at = ? WHERE id = ?`,
				res.MaxMsgID, ts, sourceID,
			); err != nil {
				return err
			}
		}
		return nil
	})
	return res, err
}

func AdvanceWatermark(ctx context.Context, d *db.Database, sourceID int64, msgID int) error {
	_, err := d.Exec(ctx,
		`UPDATE sources SET last_seen_msg_id = MAX(last_seen_msg_id, ?), updated_at = ? WHERE id = ?`,
		msgID, util.Now(), sourceID,
	)
	return err
}
