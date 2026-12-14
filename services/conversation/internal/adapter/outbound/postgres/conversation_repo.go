package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

// ConversationRepository implements UserConversationRepository and ConversationQueryStore on PostgreSQL.
type ConversationRepository struct {
	pool *pgxpool.Pool
}

var (
	_ outbound.UserConversationRepository = (*ConversationRepository)(nil)
	_ outbound.ConversationQueryStore     = (*ConversationRepository)(nil)
)

// NewConversationRepository creates a PostgreSQL-backed ConversationRepository.
func NewConversationRepository(pool *pgxpool.Pool) *ConversationRepository {
	return &ConversationRepository{pool: pool}
}

func (r *ConversationRepository) FindForUpdate(ctx context.Context, userID uint64, conversationID string) (*model.UserConversation, error) {
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	// Read-fanout sync uses the greater of the timeline and participant versions.
	// Share the timeline lock before locking a participant so a later settings or
	// read cursor cannot commit ahead of an in-flight recall. Members can run concurrently.
	if strings.HasPrefix(conversationID, "grp:") {
		if _, err := exec.Exec(ctx, `SELECT 1 FROM group_timeline_meta WHERE conversation_id = $1 FOR SHARE`, conversationID); err != nil {
			return nil, fmt.Errorf("conversation/postgres: lock group timeline for participant: %w", err)
		}
	}
	const query = `
		SELECT
			user_id, conversation_id, conv_type, fanout_mode, peer_id,
			read_seq, max_seq, min_visible_seq, unread_count,
			is_pinned, is_muted, draft,
			last_msg_id, last_msg_preview, last_msg_at,
			sync_version, updated_at
		FROM user_conversations
		WHERE user_id = $1 AND conversation_id = $2
		FOR UPDATE
	`
	return scanUserConversation(exec.QueryRow(ctx, query, int64(userID), conversationID))
}

// InitForUpdate reserves a missing participant row in the arrival transaction.
// A concurrent first message may have created it after the initial FOR UPDATE.
func (r *ConversationRepository) InitForUpdate(ctx context.Context, initial *model.UserConversation) (*model.UserConversation, error) {
	const query = `
		INSERT INTO user_conversations (user_id, conversation_id, conv_type, fanout_mode, peer_id, sync_version, updated_at)
		VALUES ($1, $2, $3, $4, $5, 0, $6)
		ON CONFLICT (user_id, conversation_id) DO NOTHING
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query, int64(initial.UserID), initial.ConversationID,
		int16(initial.ConvType), int16(initial.FanoutMode), int64(initial.PeerID), initial.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("conversation/postgres: initialize participant: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return r.FindForUpdate(ctx, initial.UserID, initial.ConversationID)
	}
	return initial, nil
}

func (r *ConversationRepository) Save(ctx context.Context, uc *model.UserConversation) error {
	const query = `
		INSERT INTO user_conversations (
			user_id, conversation_id, conv_type, fanout_mode, peer_id,
			read_seq, max_seq, min_visible_seq, unread_count,
			is_pinned, is_muted, draft,
			last_msg_id, last_msg_preview, last_msg_at,
			sync_version, updated_at
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10, $11, $12,
			$13, $14, $15,
			$16, $17
		)
		ON CONFLICT (user_id, conversation_id) DO UPDATE SET
			conv_type        = EXCLUDED.conv_type,
			fanout_mode      = EXCLUDED.fanout_mode,
			peer_id          = EXCLUDED.peer_id,
			read_seq         = EXCLUDED.read_seq,
			max_seq          = EXCLUDED.max_seq,
			min_visible_seq  = EXCLUDED.min_visible_seq,
			unread_count     = EXCLUDED.unread_count,
			is_pinned        = EXCLUDED.is_pinned,
			is_muted         = EXCLUDED.is_muted,
			draft            = EXCLUDED.draft,
			last_msg_id      = EXCLUDED.last_msg_id,
			last_msg_preview = EXCLUDED.last_msg_preview,
			last_msg_at      = EXCLUDED.last_msg_at,
			sync_version     = EXCLUDED.sync_version,
			updated_at       = EXCLUDED.updated_at
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		int64(uc.UserID),
		uc.ConversationID,
		int16(uc.ConvType),
		int16(uc.FanoutMode),
		int64(uc.PeerID),
		int64(uc.ReadSeq),
		int64(uc.MaxSeq),
		int64(uc.MinVisibleSeq),
		int32(uc.UnreadCount),
		uc.IsPinned,
		uc.IsMuted,
		uc.Draft,
		int64(uc.LastMsgID),
		uc.LastMsgPreview,
		uc.LastMsgAt,
		int64(uc.SyncVersion),
		uc.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("conversation/postgres: upsert user_conversation: %w", err)
	}
	return nil
}

func (r *ConversationRepository) UpsertGroupTimelineMeta(
	ctx context.Context,
	conversationID string,
	seq uint64,
	msgID uint64,
	preview string,
	msgAt time.Time,
	now time.Time,
) error {
	const query = `
		INSERT INTO group_timeline_meta (
			conversation_id, max_seq, last_msg_id, last_msg_preview, last_msg_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (conversation_id) DO UPDATE SET
			max_seq          = EXCLUDED.max_seq,
			last_msg_id      = EXCLUDED.last_msg_id,
			last_msg_preview = EXCLUDED.last_msg_preview,
			last_msg_at      = EXCLUDED.last_msg_at,
			updated_at       = GREATEST(group_timeline_meta.updated_at + INTERVAL '1 microsecond', EXCLUDED.updated_at)
		WHERE EXCLUDED.max_seq > group_timeline_meta.max_seq
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		conversationID,
		int64(seq),
		int64(msgID),
		preview,
		msgAt.UTC(),
		now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("conversation/postgres: upsert group_timeline_meta: %w", err)
	}
	return nil
}

func (r *ConversationRepository) GetGroupTimelineMaxSeq(ctx context.Context, conversationID string) (uint64, error) {
	const query = `
		SELECT max_seq
		FROM group_timeline_meta
		WHERE conversation_id = $1
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	var maxSeq int64
	if err := exec.QueryRow(ctx, query, conversationID).Scan(&maxSeq); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("conversation/postgres: get group_timeline_meta max_seq: %w", err)
	}
	return uint64(maxInt64(0, maxSeq)), nil
}

func (r *ConversationRepository) BatchUpsertGroupMembersOnMessage(ctx context.Context, batch outbound.GroupMessageFanoutBatch) error {
	if len(batch.MemberIDs) == 0 {
		return nil
	}

	ids := make([]int64, len(batch.MemberIDs))
	for i, uid := range batch.MemberIDs {
		ids[i] = int64(uid)
	}

	const query = `
		INSERT INTO user_conversations (
			user_id, conversation_id, conv_type, fanout_mode, peer_id,
			read_seq, max_seq, min_visible_seq, unread_count,
			is_pinned, is_muted, draft,
			last_msg_id, last_msg_preview, last_msg_at,
			sync_version, updated_at
		)
		SELECT
			uid,
			$2,
			$3,
			$4,
			$5,
			CASE WHEN uid = $6 THEN $7::BIGINT ELSE 0 END,
			$7::BIGINT,
			0,
			CASE WHEN uid = $6 THEN 0 ELSE LEAST($7::BIGINT, 2147483647)::INT END,
			FALSE,
			FALSE,
			'',
			$8,
			$9,
			$10,
			$11,
			$12
		FROM UNNEST($1::BIGINT[]) AS uid
		ORDER BY uid ASC
		ON CONFLICT (user_id, conversation_id) DO UPDATE SET
			conv_type        = EXCLUDED.conv_type,
			fanout_mode      = EXCLUDED.fanout_mode,
			peer_id          = EXCLUDED.peer_id,
			read_seq         = CASE
				WHEN user_conversations.user_id = $6 THEN GREATEST(user_conversations.read_seq, EXCLUDED.max_seq)
				ELSE user_conversations.read_seq
			END,
			max_seq          = GREATEST(user_conversations.max_seq, EXCLUDED.max_seq),
			unread_count     = CASE
				WHEN user_conversations.user_id = $6 THEN
					LEAST(GREATEST(0, GREATEST(user_conversations.max_seq, EXCLUDED.max_seq) - GREATEST(user_conversations.read_seq, EXCLUDED.max_seq)), 2147483647)::INT
				ELSE
					LEAST(GREATEST(0, GREATEST(user_conversations.max_seq, EXCLUDED.max_seq) - user_conversations.read_seq), 2147483647)::INT
			END,
			last_msg_id      = CASE WHEN EXCLUDED.max_seq > user_conversations.max_seq THEN EXCLUDED.last_msg_id ELSE user_conversations.last_msg_id END,
			last_msg_preview = CASE WHEN EXCLUDED.max_seq > user_conversations.max_seq THEN EXCLUDED.last_msg_preview ELSE user_conversations.last_msg_preview END,
			last_msg_at      = CASE WHEN EXCLUDED.max_seq > user_conversations.max_seq THEN EXCLUDED.last_msg_at ELSE user_conversations.last_msg_at END,
			sync_version     = GREATEST(user_conversations.sync_version + 1, EXCLUDED.sync_version),
			updated_at       = EXCLUDED.updated_at
		WHERE EXCLUDED.max_seq > user_conversations.max_seq
		   OR (user_conversations.user_id = $6 AND EXCLUDED.max_seq > user_conversations.read_seq)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		ids,
		batch.ConversationID,
		int16(model.ConversationTypeGroup),
		int16(model.FanoutModeWrite),
		int64(batch.GroupID),
		int64(batch.SenderID),
		int64(batch.Seq),
		int64(batch.MsgID),
		batch.Preview,
		batch.MsgAt.UTC(),
		int64(batch.SyncVersion),
		batch.Now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("conversation/postgres: batch upsert group members: %w", err)
	}
	return nil
}

func (r *ConversationRepository) InitGroupMemberConversations(
	ctx context.Context,
	memberIDs []uint64,
	conversationID string,
	groupID uint64,
	defaultMode model.FanoutMode,
	syncVersion uint64,
	now time.Time,
) error {
	if len(memberIDs) == 0 {
		return nil
	}

	ids := make([]int64, len(memberIDs))
	for i, uid := range memberIDs {
		ids[i] = int64(uid)
	}

	const query = `
		INSERT INTO user_conversations (
			user_id, conversation_id, conv_type, fanout_mode, peer_id,
			read_seq, max_seq, min_visible_seq, unread_count,
			is_pinned, is_muted, draft,
			last_msg_id, last_msg_preview, last_msg_at,
			sync_version, updated_at
		)
		SELECT
			uid,
			$2::VARCHAR(64),
			$3::SMALLINT,
			COALESCE((SELECT fanout_mode FROM user_conversations WHERE conversation_id = $2::VARCHAR(64) LIMIT 1), $4::SMALLINT),
			$5::BIGINT,
			0, 0, 0, 0,
			FALSE, FALSE, '',
			0, '', NULL,
			$6::BIGINT,
			$7::TIMESTAMPTZ
		FROM UNNEST($1::BIGINT[]) AS uid
		ORDER BY uid ASC
		ON CONFLICT (user_id, conversation_id) DO NOTHING
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		ids,
		conversationID,
		int16(model.ConversationTypeGroup),
		int16(defaultMode.Normalize()),
		int64(groupID),
		int64(syncVersion),
		now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("conversation/postgres: init group member conversations: %w", err)
	}
	return nil
}

func (r *ConversationRepository) DeleteGroupMemberConversations(
	ctx context.Context,
	memberIDs []uint64,
	conversationID string,
) error {
	if len(memberIDs) == 0 {
		return nil
	}

	ids := make([]int64, len(memberIDs))
	for i, uid := range memberIDs {
		ids[i] = int64(uid)
	}

	const query = `
		DELETE FROM user_conversations
		WHERE conversation_id = $1 AND user_id = ANY($2::BIGINT[])
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query, conversationID, ids)
	if err != nil {
		return fmt.Errorf("conversation/postgres: delete group member conversations: %w", err)
	}
	return nil
}

func (r *ConversationRepository) UpdateGroupFanoutMode(
	ctx context.Context,
	conversationID string,
	newMode model.FanoutMode,
	syncVersion uint64,
	now time.Time,
) error {
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	normalizedMode := newMode.Normalize()
	nowUTC := now.UTC()

	if normalizedMode == model.FanoutModeRead {
		const seedMetaQuery = `
			INSERT INTO group_timeline_meta (
				conversation_id, max_seq, last_msg_id, last_msg_preview, last_msg_at, updated_at
			)
			SELECT
				$1::VARCHAR(64),
				COALESCE(uc.max_seq, 0),
				COALESCE(uc.last_msg_id, 0),
				COALESCE(uc.last_msg_preview, ''),
				uc.last_msg_at,
				$2::TIMESTAMPTZ
			FROM (SELECT 1) AS dummy
			LEFT JOIN LATERAL (
				SELECT max_seq, last_msg_id, last_msg_preview, last_msg_at
				FROM user_conversations
				WHERE conversation_id = $1::VARCHAR(64)
				ORDER BY max_seq DESC
				LIMIT 1
			) uc ON TRUE
			ON CONFLICT (conversation_id) DO UPDATE SET
				max_seq          = CASE WHEN EXCLUDED.max_seq > group_timeline_meta.max_seq THEN EXCLUDED.max_seq ELSE group_timeline_meta.max_seq END,
				last_msg_id      = CASE WHEN EXCLUDED.max_seq > group_timeline_meta.max_seq THEN EXCLUDED.last_msg_id ELSE group_timeline_meta.last_msg_id END,
				last_msg_preview = CASE WHEN EXCLUDED.max_seq > group_timeline_meta.max_seq THEN EXCLUDED.last_msg_preview ELSE group_timeline_meta.last_msg_preview END,
				last_msg_at      = CASE WHEN EXCLUDED.max_seq > group_timeline_meta.max_seq THEN EXCLUDED.last_msg_at ELSE group_timeline_meta.last_msg_at END,
				updated_at       = GREATEST(group_timeline_meta.updated_at, EXCLUDED.updated_at)
		`
		if _, err := exec.Exec(ctx, seedMetaQuery, conversationID, nowUTC); err != nil {
			return fmt.Errorf("conversation/postgres: seed group_timeline_meta on read mode: %w", err)
		}
	}

	const updateRowsQuery = `
		UPDATE user_conversations uc
		SET
			fanout_mode      = $2::SMALLINT,
			max_seq          = CASE
				WHEN $2::SMALLINT = 1 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > uc.max_seq THEN gtm.max_seq
				ELSE uc.max_seq
			END,
			unread_count     = CASE
				WHEN $2::SMALLINT = 1 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > uc.max_seq THEN
					LEAST(GREATEST(0, gtm.max_seq - uc.read_seq), 2147483647)::INT
				ELSE uc.unread_count
			END,
			last_msg_id      = CASE
				WHEN $2::SMALLINT = 1 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > uc.max_seq THEN gtm.last_msg_id
				ELSE uc.last_msg_id
			END,
			last_msg_preview = CASE
				WHEN $2::SMALLINT = 1 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > uc.max_seq THEN gtm.last_msg_preview
				ELSE uc.last_msg_preview
			END,
			last_msg_at      = CASE
				WHEN $2::SMALLINT = 1 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > uc.max_seq THEN gtm.last_msg_at
				ELSE uc.last_msg_at
			END,
			sync_version     = GREATEST(uc.sync_version + 1, $3::BIGINT),
			updated_at       = $4::TIMESTAMPTZ
		FROM (SELECT 1) AS dummy
		LEFT JOIN group_timeline_meta gtm ON gtm.conversation_id = $1::VARCHAR(64)
		WHERE uc.conversation_id = $1::VARCHAR(64)
	`
	if _, err := exec.Exec(ctx, updateRowsQuery,
		conversationID,
		int16(normalizedMode),
		int64(syncVersion),
		nowUTC,
	); err != nil {
		return fmt.Errorf("conversation/postgres: update group fanout_mode: %w", err)
	}
	return nil
}

func (r *ConversationRepository) RefreshLastMsgPreviewOnRecall(
	ctx context.Context,
	conversationID string,
	recalledMsgID uint64,
	recallPreview string,
	syncVersion uint64,
	now time.Time,
) error {
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	nowUTC := now.UTC()

	// The first recall advances the cursor even if the text was the literal recall
	// preview. Lock the timeline before participant rows, as for acceptance.
	const updateGroupMetaQuery = `
		UPDATE group_timeline_meta
		SET
			last_msg_preview = $3::VARCHAR(512),
			updated_at       = GREATEST(updated_at + INTERVAL '1 microsecond', $4::TIMESTAMPTZ)
		WHERE conversation_id = $1
		  AND last_msg_id = $2::BIGINT
	`
	if _, err := exec.Exec(ctx, updateGroupMetaQuery,
		conversationID,
		int64(recalledMsgID),
		recallPreview,
		nowUTC,
	); err != nil {
		return fmt.Errorf("conversation/postgres: refresh group_timeline_meta preview on recall: %w", err)
	}

	const updateUserConvsQuery = `
		WITH targets AS (
			SELECT user_id, conversation_id FROM user_conversations
			WHERE conversation_id = $1 AND last_msg_id = $2::BIGINT
			ORDER BY user_id FOR UPDATE
		)
		UPDATE user_conversations AS uc
		SET
			last_msg_preview = $3::VARCHAR(512),
			sync_version     = GREATEST(uc.sync_version + 1, $4::BIGINT),
			updated_at       = $5::TIMESTAMPTZ
		FROM targets
		WHERE uc.user_id = targets.user_id AND uc.conversation_id = targets.conversation_id
		  AND uc.last_msg_id = $2::BIGINT
	`
	if _, err := exec.Exec(ctx, updateUserConvsQuery,
		conversationID,
		int64(recalledMsgID),
		recallPreview,
		int64(syncVersion),
		nowUTC,
	); err != nil {
		return fmt.Errorf("conversation/postgres: refresh user_conversations preview on recall: %w", err)
	}
	return nil
}

// Keep the lock separate from the marker statement so READ COMMITTED takes a fresh
// snapshot after any wait. Hash collisions only serialize unrelated message keys.
func lockMessageRecall(ctx context.Context, conversationID string, msgID uint64) (pgx.Tx, error) {
	tx, ok := pgstorage.TxFromContext(ctx)
	if !ok {
		return nil, errors.New("conversation/postgres: message recall lock requires transaction")
	}
	const query = `SELECT pg_advisory_xact_lock(hashtextextended($1::TEXT || ':' || $2::BIGINT::TEXT, 0))`
	if _, err := tx.Exec(ctx, query, conversationID, int64(msgID)); err != nil {
		return nil, fmt.Errorf("conversation/postgres: lock message recall: %w", err)
	}
	return tx, nil
}

func (r *ConversationRepository) IsMessageRecalledForUpdate(ctx context.Context, conversationID string, msgID uint64) (bool, error) {
	tx, err := lockMessageRecall(ctx, conversationID, msgID)
	if err != nil {
		return false, err
	}
	const query = `
		SELECT EXISTS (
			SELECT 1 FROM message_recalls
			WHERE conversation_id = $1 AND msg_id = $2::BIGINT
		)
	`
	var recalled bool
	if err := tx.QueryRow(ctx, query, conversationID, int64(msgID)).Scan(&recalled); err != nil {
		return false, fmt.Errorf("conversation/postgres: check message recall: %w", err)
	}
	return recalled, nil
}

func (r *ConversationRepository) TryMarkMessageRecalled(ctx context.Context, conversationID string, msgID uint64) (bool, error) {
	tx, err := lockMessageRecall(ctx, conversationID, msgID)
	if err != nil {
		return false, err
	}
	const query = `
		INSERT INTO message_recalls (conversation_id, msg_id)
		VALUES ($1, $2::BIGINT)
		ON CONFLICT (conversation_id, msg_id) DO NOTHING
	`
	tag, err := tx.Exec(ctx, query, conversationID, int64(msgID))
	if err != nil {
		return false, fmt.Errorf("conversation/postgres: insert message recall marker: %w", err)
	}
	if tag.RowsAffected() > 0 && strings.HasPrefix(conversationID, "grp:") {
		// Wait for earlier participant changes before the handler allocates the recall version.
		const lockTimeline = `SELECT 1 FROM group_timeline_meta WHERE conversation_id = $1 AND last_msg_id = $2 FOR UPDATE`
		if _, err := tx.Exec(ctx, lockTimeline, conversationID, int64(msgID)); err != nil {
			return false, fmt.Errorf("conversation/postgres: lock group timeline for recall: %w", err)
		}
	}
	return tag.RowsAffected() > 0, nil
}

func (r *ConversationRepository) SyncByUser(
	ctx context.Context,
	userID uint64,
	sinceVersion uint64,
	limit int,
) ([]*model.UserConversation, uint64, bool, error) {
	const query = `
		WITH effective_convs AS (
			SELECT
				uc.user_id,
				uc.conversation_id,
				uc.conv_type,
				uc.fanout_mode,
				uc.peer_id,
				uc.read_seq,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0
					THEN GREATEST(uc.max_seq, gtm.max_seq)
					ELSE uc.max_seq
				END AS eff_max_seq,
				uc.min_visible_seq,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0
					THEN LEAST(GREATEST(0, GREATEST(uc.max_seq, gtm.max_seq) - uc.read_seq), 2147483647)::INT
					ELSE uc.unread_count
				END AS eff_unread_count,
				uc.is_pinned,
				uc.is_muted,
				uc.draft,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0 AND gtm.max_seq >= uc.max_seq
					THEN gtm.last_msg_id
					ELSE uc.last_msg_id
				END AS eff_last_msg_id,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0 AND gtm.max_seq >= uc.max_seq
					THEN gtm.last_msg_preview
					ELSE uc.last_msg_preview
				END AS eff_last_msg_preview,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0 AND gtm.max_seq >= uc.max_seq
					THEN gtm.last_msg_at
					ELSE uc.last_msg_at
				END AS eff_last_msg_at,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0
					THEN GREATEST(uc.sync_version, (EXTRACT(EPOCH FROM gtm.updated_at) * 1000000)::BIGINT)
					ELSE uc.sync_version
				END AS eff_sync_version,
				CASE
					WHEN uc.fanout_mode = 2 AND gtm.max_seq IS NOT NULL AND gtm.max_seq > 0 AND gtm.updated_at > uc.updated_at
					THEN gtm.updated_at
					ELSE uc.updated_at
				END AS eff_updated_at
			FROM user_conversations uc
			LEFT JOIN group_timeline_meta gtm
				ON gtm.conversation_id = uc.conversation_id
			WHERE uc.user_id = $1
		)
		SELECT
			user_id, conversation_id, conv_type, fanout_mode, peer_id,
			read_seq, eff_max_seq, min_visible_seq, eff_unread_count,
			is_pinned, is_muted, draft,
			eff_last_msg_id, eff_last_msg_preview, eff_last_msg_at,
			eff_sync_version, eff_updated_at
		FROM effective_convs
		WHERE eff_sync_version > $2
		ORDER BY eff_sync_version ASC, conversation_id ASC
		LIMIT $3
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(userID), int64(sinceVersion), limit+1)
	if err != nil {
		return nil, sinceVersion, false, fmt.Errorf("conversation/postgres: sync conversations: %w", err)
	}
	defer rows.Close()

	items := make([]*model.UserConversation, 0, limit)
	for rows.Next() {
		uc, scanErr := scanUserConversation(rows)
		if scanErr != nil {
			return nil, sinceVersion, false, scanErr
		}
		items = append(items, uc)
	}
	if err := rows.Err(); err != nil {
		return nil, sinceVersion, false, fmt.Errorf("conversation/postgres: iterate sync rows: %w", err)
	}

	hasMore := false
	if len(items) > limit {
		hasMore = true
		items = items[:limit]
	}

	latestVersion := sinceVersion
	if len(items) > 0 {
		latestVersion = items[len(items)-1].SyncVersion
	}
	return items, latestVersion, hasMore, nil
}

func (r *ConversationRepository) GetMuteStatus(ctx context.Context, conversationID string, userIDs []uint64) (map[uint64]bool, error) {
	result := make(map[uint64]bool, len(userIDs))
	if len(userIDs) == 0 {
		return result, nil
	}

	ids := make([]int64, len(userIDs))
	for i, uid := range userIDs {
		ids[i] = int64(uid)
		result[uid] = false
	}

	const query = `
		SELECT user_id, is_muted
		FROM user_conversations
		WHERE conversation_id = $1 AND user_id = ANY($2)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, conversationID, ids)
	if err != nil {
		return nil, fmt.Errorf("conversation/postgres: get mute status: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			uid   int64
			muted bool
		)
		if err := rows.Scan(&uid, &muted); err != nil {
			return nil, fmt.Errorf("conversation/postgres: scan mute status: %w", err)
		}
		result[uint64(uid)] = muted
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conversation/postgres: iterate mute status: %w", err)
	}
	return result, nil
}

func (r *ConversationRepository) ListAccessible(ctx context.Context, userID uint64) ([]outbound.AccessibleConversationRecord, error) {
	const query = `
		SELECT conversation_id, min_visible_seq
		FROM user_conversations
		WHERE user_id = $1
		ORDER BY sync_version DESC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(userID))
	if err != nil {
		return nil, fmt.Errorf("conversation/postgres: list accessible conversations: %w", err)
	}
	defer rows.Close()

	var out []outbound.AccessibleConversationRecord
	for rows.Next() {
		var (
			convID        string
			minVisibleSeq int64
		)
		if err := rows.Scan(&convID, &minVisibleSeq); err != nil {
			return nil, fmt.Errorf("conversation/postgres: scan accessible conversation: %w", err)
		}
		out = append(out, outbound.AccessibleConversationRecord{
			ConversationID: convID,
			MinVisibleSeq:  uint64(maxInt64(0, minVisibleSeq)),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conversation/postgres: iterate accessible conversations: %w", err)
	}
	return out, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUserConversation(row rowScanner) (*model.UserConversation, error) {
	var (
		userID         int64
		conversationID string
		convType       int16
		fanoutMode     int16
		peerID         int64
		readSeq        int64
		maxSeq         int64
		minVisibleSeq  int64
		unreadCount    int32
		isPinned       bool
		isMuted        bool
		draft          string
		lastMsgID      int64
		lastMsgPreview string
		lastMsgAt      *time.Time
		syncVersion    int64
		updatedAt      time.Time
	)
	if err := row.Scan(
		&userID,
		&conversationID,
		&convType,
		&fanoutMode,
		&peerID,
		&readSeq,
		&maxSeq,
		&minVisibleSeq,
		&unreadCount,
		&isPinned,
		&isMuted,
		&draft,
		&lastMsgID,
		&lastMsgPreview,
		&lastMsgAt,
		&syncVersion,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrConversationNotFound
		}
		return nil, fmt.Errorf("conversation/postgres: scan user_conversation: %w", err)
	}
	if unreadCount < 0 {
		unreadCount = 0
	}
	return model.ReconstructUserConversation(
		uint64(maxInt64(0, userID)),
		conversationID,
		model.ConversationType(convType),
		model.FanoutMode(fanoutMode),
		uint64(maxInt64(0, peerID)),
		uint64(maxInt64(0, readSeq)),
		uint64(maxInt64(0, maxSeq)),
		uint64(maxInt64(0, minVisibleSeq)),
		uint32(unreadCount),
		isPinned,
		isMuted,
		draft,
		uint64(lastMsgID),
		lastMsgPreview,
		lastMsgAt,
		uint64(maxInt64(0, syncVersion)),
		updatedAt,
	), nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
