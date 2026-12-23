package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/botnick/telegram-media-downloader/core-service/internal/engine"
	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
	"github.com/gotd/td/tg"
)

// monitorGroup is one configured group with its per-message filters
// pre-indexed, so the hot monitor path does no JSON decoding or linear
// scans: group lookup is a map hit and user/topic membership is a set hit.
type monitorGroup struct {
	id             string
	name           string
	enabled        bool
	suspended      bool
	completed      bool
	monitorAccount string
	ownerPeerID    string
	commentsOf     string
	filters        map[string]any
	trackEnabled   bool
	trackMode      string
	trackedIDs     map[string]bool
	trackedNames   map[string]bool
	topicsEnabled  bool
	topicsMode     string
	topicIDs       map[int]bool
}

// monitorConfig is a parsed snapshot of the monitor-relevant config. It is
// rebuilt only when the stored config JSON changes (monitorSnapshot), so
// per-message filtering works on already-parsed values.
type monitorConfig struct {
	groups             map[string]*monitorGroup
	globalTrackedIDs   map[string]bool
	globalTrackedNames map[string]bool
	diskManagement     map[string]any
	sizeExempt         map[string]bool
}

func newMonitorConfig(cfg map[string]any) *monitorConfig {
	mc := &monitorConfig{
		groups:             map[string]*monitorGroup{},
		globalTrackedIDs:   map[string]bool{},
		globalTrackedNames: map[string]bool{},
		sizeExempt:         map[string]bool{},
	}
	if cfg == nil {
		return mc
	}
	for _, g := range configuredGroupList(cfg) {
		id := toString(g["id"])
		if id == "" {
			continue
		}
		if _, ok := mc.groups[id]; ok {
			continue // first entry wins, like the linear scans did
		}
		mg := &monitorGroup{
			id: id, name: toString(g["name"]),
			enabled: g["enabled"] == true, suspended: g["suspended"] == true, completed: g["completed"] == true,
			monitorAccount: toString(g["monitorAccount"]), ownerPeerID: toString(g["ownerPeerId"]), commentsOf: toString(g["commentsOf"]),
		}
		if filters, ok := g["filters"].(map[string]any); ok {
			mg.filters = filters
		}
		if users, ok := g["trackUsers"].(map[string]any); ok {
			mg.trackEnabled = users["enabled"] == true
			mg.trackMode = toString(users["mode"])
			mg.trackedIDs, mg.trackedNames = trackedUserSets(users["users"])
		}
		if topics, ok := g["topics"].(map[string]any); ok {
			mg.topicsEnabled = topics["enabled"] == true
			mg.topicsMode = toString(topics["mode"])
			mg.topicIDs = map[int]bool{}
			if ids, ok := topics["ids"].([]any); ok {
				for _, raw := range ids {
					mg.topicIDs[int(number(raw, 0))] = true
				}
			}
		}
		mc.groups[id] = mg
	}
	mc.globalTrackedIDs, mc.globalTrackedNames = trackedUserSets(cfg["globalTrackedUsers"])
	if dm, ok := cfg["diskManagement"].(map[string]any); ok {
		mc.diskManagement = dm
		if ids, ok := dm["sizeLimitExemptGroups"].([]any); ok {
			for _, raw := range ids {
				if id, ok := raw.(string); ok && id != "" {
					mc.sizeExempt[id] = true
				}
			}
		}
	}
	return mc
}

// trackedUserSets indexes a tracked-users list by id and by lowercased
// username (without a leading @), matching the old linear scan: an entry
// matches on either its id or its username.
func trackedUserSets(value any) (map[string]bool, map[string]bool) {
	ids := map[string]bool{}
	names := map[string]bool{}
	list, _ := value.([]any)
	for _, raw := range list {
		u, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if id := toString(u["id"]); id != "" {
			ids[id] = true
		}
		if name := strings.TrimPrefix(toString(u["username"]), "@"); name != "" {
			names[strings.ToLower(name)] = true
		}
	}
	return ids, names
}

// monitorSnapshot returns the parsed monitor config, rebuilding it only
// when the stored config JSON changed. The raw-string comparison is the
// invalidation: every config writer goes through the kv row, so a changed
// row always rebuilds and an unchanged row never re-parses.
func (a *App) monitorSnapshot(ctx context.Context) (*monitorConfig, error) {
	var raw string
	err := a.db.Writer.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = 'config'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		raw = ""
	} else if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	a.monitorMu.RLock()
	if a.monitorCfg != nil && a.monitorCfgRaw == raw {
		mc := a.monitorCfg
		a.monitorMu.RUnlock()
		return mc, nil
	}
	a.monitorMu.RUnlock()
	var cfg map[string]any
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			return nil, fmt.Errorf("decode config: %w", err)
		}
	}
	if cfg == nil {
		cfg = map[string]any{}
	}
	mc := newMonitorConfig(cfg)
	a.monitorMu.Lock()
	a.monitorCfg, a.monitorCfgRaw = mc, raw
	a.monitorMu.Unlock()
	return mc, nil
}

func (a *App) monitorFilter(ctx context.Context, accountID string, message *tg.Message, updates tg.UpdatesClass) (engine.Target, bool, error) {
	mc, err := a.monitorSnapshot(ctx)
	if err != nil {
		return engine.Target{}, false, err
	}
	return a.monitorFilterSnapshot(ctx, mc, accountID, message, updates)
}

// monitorFilterConfig keeps the old entry point for callers that already
// hold a config map (URL ingestion, queued work): the snapshot is built
// from the supplied map instead of the cached one.
func (a *App) monitorFilterConfig(ctx context.Context, cfg map[string]any, accountID string, message *tg.Message, updates tg.UpdatesClass) (engine.Target, bool, error) {
	return a.monitorFilterSnapshot(ctx, newMonitorConfig(cfg), accountID, message, updates)
}

func (a *App) monitorFilterSnapshot(ctx context.Context, mc *monitorConfig, accountID string, message *tg.Message, updates tg.UpdatesClass) (engine.Target, bool, error) {
	media, err := telegram.MessageAttachment(message)
	if err != nil {
		return engine.Target{}, false, err
	}
	var rawID string
	switch peer := message.PeerID.(type) {
	case *tg.PeerChannel:
		rawID = strconv.FormatInt(peer.ChannelID, 10)
	case *tg.PeerChat:
		rawID = strconv.FormatInt(peer.ChatID, 10)
	case *tg.PeerUser:
		rawID = strconv.FormatInt(peer.UserID, 10)
	}
	// Prefer an exact marked ID over historical unsigned IDs.
	group := mc.groups[media.GroupID]
	if group == nil {
		group = mc.groups[rawID]
	}
	if group == nil || (!group.enabled && engine.Origin(ctx) != "history" && engine.Origin(ctx) != "url" && engine.Origin(ctx) != "stories") || group.suspended || group.completed {
		return engine.Target{}, false, nil
	}
	if group.monitorAccount != "" && group.monitorAccount != accountID {
		return engine.Target{}, false, nil
	}
	if group.ownerPeerID != "" && group.ownerPeerID != "local" {
		self, err := a.selfPeerID(ctx)
		if err != nil {
			return engine.Target{}, false, err
		}
		if self != group.ownerPeerID {
			return engine.Target{}, false, nil
		}
	}
	// An explicit message link selects its media regardless of subscription
	// filters. Account pinning, suspension and peer ownership still apply.
	if engine.Origin(ctx) == "url" || engine.Origin(ctx) == "stories" {
		return engine.Target{ID: group.id, Name: group.name}, true, nil
	}
	// A channel's posts are copied into its discussion group; when this
	// group is that comments group, skip the copies so the channel's
	// files are not downloaded twice.
	if channel := commentsChannelID(group.commentsOf); channel != 0 && isAutomaticForward(message, channel) {
		return engine.Target{}, false, nil
	}
	key := media.FilterKey()
	if group.filters[key] == false || (key == "stickers" && group.filters[key] != true) {
		return engine.Target{}, false, nil
	}
	if mc.oversized(key, media, group.id) {
		return engine.Target{}, false, nil
	}
	if group.trackEnabled && group.trackMode != "all" {
		sender := ""
		if peer, ok := message.FromID.(*tg.PeerUser); ok {
			sender = strconv.FormatInt(peer.UserID, 10)
		}
		username := ""
		var entities []tg.UserClass
		switch u := updates.(type) {
		case *tg.Updates:
			entities = u.Users
		case *tg.UpdatesCombined:
			entities = u.Users
		}
		for _, entity := range entities {
			if user, ok := entity.(*tg.User); ok && strconv.FormatInt(user.ID, 10) == sender {
				username = user.Username
				break
			}
		}
		tracked := false
		if sender != "" && (group.trackedIDs[sender] || mc.globalTrackedIDs[sender]) {
			tracked = true
		}
		if username != "" {
			lower := strings.ToLower(username)
			if group.trackedNames[lower] || mc.globalTrackedNames[lower] {
				tracked = true
			}
		}
		if group.trackMode == "whitelist" && !tracked || group.trackMode == "blacklist" && tracked {
			return engine.Target{}, false, nil
		}
	}
	if reply, ok := message.ReplyTo.(*tg.MessageReplyHeader); ok && reply.ForumTopic && group.topicsEnabled {
		topic := reply.ReplyToMsgID
		if reply.ReplyToTopID != 0 {
			topic = reply.ReplyToTopID
		}
		listed := group.topicIDs[topic]
		if group.topicsMode == "whitelist" && !listed || group.topicsMode == "blacklist" && listed {
			return engine.Target{}, false, nil
		}
	}
	return engine.Target{ID: group.id, Name: group.name}, true, nil
}

// oversized applies diskManagement.maxVideoSize / maxImageSize (#131).
// Videos and photos sent as files count too. Explicit links and stories
// return before this check, so a user can still fetch one big file on purpose.
func oversized(cfg map[string]any, key string, media telegram.Attachment, groupID string) bool {
	dm, _ := cfg["diskManagement"].(map[string]any)
	if dm == nil || media.Identity.Size <= 0 {
		return false
	}
	exempt := map[string]bool{}
	if ids, ok := dm["sizeLimitExemptGroups"].([]any); ok {
		for _, raw := range ids {
			if id, ok := raw.(string); ok && id != "" {
				exempt[id] = true
			}
		}
	}
	return oversizedWith(dm, exempt, key, media, groupID)
}

func (mc *monitorConfig) oversized(key string, media telegram.Attachment, groupID string) bool {
	if mc.diskManagement == nil || media.Identity.Size <= 0 {
		return false
	}
	return oversizedWith(mc.diskManagement, mc.sizeExempt, key, media, groupID)
}

func oversizedWith(dm map[string]any, exempt map[string]bool, key string, media telegram.Attachment, groupID string) bool {
	if exempt[groupID] || exempt[media.GroupID] {
		return false
	}
	mime := strings.ToLower(media.Facts.Mime)
	var limit int64
	switch {
	case key == "videos" || key == "files" && strings.HasPrefix(mime, "video/"):
		limit = parseDiskSize(dm["maxVideoSize"])
	case key == "photos" || key == "files" && strings.HasPrefix(mime, "image/"):
		limit = parseDiskSize(dm["maxImageSize"])
	}
	return limit > 0 && media.Identity.Size > limit
}

// commentsChannelID reads a marked channel id (-100…) or 0.
func commentsChannelID(marked string) int64 {
	id, err := strconv.ParseInt(marked, 10, 64)
	if err != nil || id >= -1000000000000 {
		return 0
	}
	return -1000000000000 - id
}

// isAutomaticForward reports the copy of a channel post that Telegram puts
// in the channel's discussion group, so comments can be read under it. A
// comments chat (#141) downloads the comments, not the posts again.
func isAutomaticForward(message *tg.Message, channel int64) bool {
	fwd, ok := message.GetFwdFrom()
	if !ok || fwd.ChannelPost == 0 {
		return false
	}
	from, ok := fwd.FromID.(*tg.PeerChannel)
	if !ok || from.ChannelID != channel {
		return false
	}
	saved, ok := fwd.SavedFromPeer.(*tg.PeerChannel)
	return ok && saved.ChannelID == channel
}
