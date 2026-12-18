package invocationdb

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/build_event_protocol/invocation_format"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/query_builder"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	aclpb "github.com/buildbuddy-io/buildbuddy/proto/acl"
	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	inspb "github.com/buildbuddy-io/buildbuddy/proto/invocation_status"
	telpb "github.com/buildbuddy-io/buildbuddy/proto/telemetry"
	uidpb "github.com/buildbuddy-io/buildbuddy/proto/user_id"
)

// invocationReconnectWindow is how long after an incomplete invocation's
// last DB update the invocation may still be retried. An incomplete
// invocation whose row has not been updated within this window is assumed to
// be abandoned and may not be retried.
//
// Note: keep this in sync with executionExpiration in
// enterprise/server/backends/redis_execution_collector/redis_execution_collector.go.
const invocationReconnectWindow = 4 * time.Hour

type InvocationDB struct {
	env environment.Env
	h   interfaces.DBHandle
}

func NewInvocationDB(env environment.Env, h interfaces.DBHandle) *InvocationDB {
	return &InvocationDB{
		env: env,
		h:   h,
	}
}

func getACL(i *tables.Invocation) *aclpb.ACL {
	return perms.ToACLProto(&uidpb.UserId{Id: i.UserID}, i.GroupID, i.Perms)
}

func (d *InvocationDB) registerInvocationAttempt(ctx context.Context, ti *tables.Invocation) (bool, error) {
	ti.Attempt = 1
	// First, try inserting the invocation. This will work for first attempts.
	result := d.h.GORM(ctx, "invocationdb_insert_invocation").Clauses(clause.OnConflict{DoNothing: true}).Create(ti)
	if result.Error != nil {
		return false, result.Error
	} else if result.RowsAffected > 0 {
		// Insert worked; we're done.
		return true, nil
	}
	// Missing API key rows are placeholders, not invocation attempts. If the
	// insert conflicted, do not let the placeholder overwrite an existing row.
	if ti.InvocationStatus == int64(inspb.InvocationStatus_MISSING_API_KEY_INVOCATION_STATUS) {
		return false, nil
	}
	// Insert failed due to conflict; update the existing row instead.
	created := false
	err := d.h.Transaction(ctx, func(tx interfaces.DB) error {
		existing := &tables.Invocation{}
		err := tx.NewQuery(ctx, "invocationdb_find_existing_attempt").Raw(`
				SELECT attempt, invocation_status, user_id, group_id FROM "Invocations"
				WHERE invocation_id = ? AND invocation_status <> ?
				AND (invocation_status = ? OR updated_at_usec > ?)
				`+d.h.SelectForUpdateModifier(),
			ti.InvocationID,
			int64(inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS),
			int64(inspb.InvocationStatus_MISSING_API_KEY_INVOCATION_STATUS),
			tx.NowFunc().Add(-invocationReconnectWindow).UnixMicro(),
		).Take(existing)
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				// The invocation either succeeded or is past the reconnect
				// window. It may not be re-attempted.
				return nil
			}
			return err
		}

		if existing.InvocationStatus == int64(inspb.InvocationStatus_MISSING_API_KEY_INVOCATION_STATUS) {
			ti.Attempt = 1
		} else if existing.GroupID != ti.GroupID || existing.UserID != ti.UserID {
			return status.PermissionDeniedErrorf("invocation %q belongs to a different owner", ti.InvocationID)
		} else if existing.Attempt == 0 {
			// This invocation was attempted before we added Attempt count, this is at
			// least the second attempt.
			ti.Attempt = 2
		} else {
			ti.Attempt = existing.Attempt + 1
		}
		result = tx.GORM(ctx, "invocationdb_update_invocation_attempt").Updates(ti)
		created = result.RowsAffected > 0
		return result.Error
	})
	return created, err
}

func (d *InvocationDB) CreateInvocation(ctx context.Context, ti *tables.Invocation) (bool, error) {
	permissions, err := perms.ForAuthenticatedGroup(ctx, d.env)
	if err != nil {
		return false, err
	}

	caps, err := capabilities.ForAuthenticatedUser(ctx, d.env.GetAuthenticator())
	if err != nil {
		// Set empty capabilities by default
		caps = []cappb.Capability{}
	}

	ti.UserID = permissions.UserID
	ti.GroupID = permissions.GroupID
	ti.Perms = ti.Perms | permissions.Perms
	ti.CreatedWithCapabilities = capabilities.ToInt(caps)
	return d.registerInvocationAttempt(ctx, ti)
}

// UpdateInvocation updates an existing invocation with the given
// id and attempt number. It returns whether a row was updated.
func (d *InvocationDB) UpdateInvocation(ctx context.Context, ti *tables.Invocation) (bool, error) {
	return retry.Do(ctx, retry.DefaultOptions(), func(ctx context.Context) (bool, error) {
		updated := false
		err := d.h.Transaction(ctx, func(tx interfaces.DB) error {
			// Look up current perms to preserve current share status of the invocation.
			if ti != nil && ti.Perms != 0 && ti.Perms&perms.OTHERS_READ == 0 {
				var existing tables.Invocation
				q := `SELECT perms FROM "Invocations" WHERE invocation_id = ? AND attempt = ? ` + d.h.SelectForUpdateModifier()
				if err := tx.NewQuery(ctx, "invocationdb_get_invocation_perms_for_update").Raw(
					q,
					ti.InvocationID,
					ti.Attempt,
				).Take(&existing); err != nil {
					if !errors.Is(err, gorm.ErrRecordNotFound) {
						return err
					}
				} else if existing.Perms&perms.OTHERS_READ != 0 {
					ti.Perms |= perms.OTHERS_READ
				}
			}

			result := tx.GORM(ctx, "invocationdb_update_invocation").Where(
				"invocation_id = ? AND attempt = ?", ti.InvocationID, ti.Attempt).Updates(ti)
			updated = result.RowsAffected > 0
			return result.Error
		})

		if d.h.IsDeadlockError(err) {
			return updated, status.UnavailableErrorf("update invocation %s: deadlock: %s", ti.InvocationID, err)
		} else if err != nil {
			// Don't retry non-deadlock errors.
			return updated, retry.NonRetryableError(err)
		}
		return updated, nil
	})
}

func (d *InvocationDB) UpdateInvocationACL(ctx context.Context, authenticatedUser *interfaces.UserInfo, invocationID string, acl *aclpb.ACL) error {
	p, err := perms.FromACL(acl)
	if err != nil {
		return err
	}
	return d.h.Transaction(ctx, func(tx interfaces.DB) error {
		var in tables.Invocation
		if err := tx.NewQuery(ctx, "invocationdb_get_invocation_for_update_acl").Raw(
			`SELECT user_id, group_id, perms FROM "Invocations" WHERE invocation_id = ?`, invocationID).Take(&in); err != nil {
			return err
		}
		var group tables.Group
		if err := tx.NewQuery(ctx, "invocationdb_get_group_for_update_acl").Raw(
			`SELECT sharing_enabled FROM "Groups" WHERE group_id = ?`, in.GroupID).Take(&group); err != nil {
			return err
		}
		if !group.SharingEnabled {
			return status.PermissionDeniedError("Your organization does not allow this action.")
		}

		if err := perms.AuthorizeWrite(authenticatedUser, getACL(&in)); err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_update_invocation_acl").Raw(
			`UPDATE "Invocations" SET perms = ? WHERE invocation_id = ?`, p, invocationID).Exec().Error; err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_update_execution_acl").Raw(
			`UPDATE "Executions" SET perms = ? WHERE invocation_id = ?`, p, invocationID).Exec().Error; err != nil {
			return err
		}
		return nil
	})
}

func (d *InvocationDB) LookupInvocation(ctx context.Context, invocationID string) (*tables.Invocation, error) {
	ti := &tables.Invocation{}
	if err := d.h.NewQuery(ctx, "invocationdb_get_invocation").Raw(
		`SELECT * FROM "Invocations" WHERE invocation_id = ?`, invocationID).Take(ti); err != nil {
		return nil, err
	}
	if ti.Perms&perms.OTHERS_READ == 0 {
		u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
		if err != nil {
			return nil, err
		}
		if err := perms.AuthorizeRead(u, getACL(ti)); err != nil {
			return nil, err
		}
	}
	return ti, nil
}

func (d *InvocationDB) LookupChildInvocations(ctx context.Context, parentRunID string) ([]string, error) {
	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	rq := d.h.NewQuery(ctx, "invocationdb_get_child_invocations").Raw(
		`SELECT invocation_id FROM "Invocations" WHERE parent_run_id = ? AND group_id = ? ORDER BY created_at_usec`, parentRunID, u.GetGroupID())
	iids := make([]string, 0)
	err = db.ScanEach(rq, func(ctx context.Context, inv *tables.Invocation) error {
		iids = append(iids, inv.InvocationID)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return iids, nil
}

func (d *InvocationDB) LookupGroupFromInvocation(ctx context.Context, invocationID string) (*tables.Group, error) {
	ti := &tables.Group{}
	q := query_builder.NewQuery(`SELECT * FROM "Groups" as g JOIN "Invocations" as i ON g.group_id = i.group_id`)
	q = q.AddWhereClause(`i.invocation_id = ?`, invocationID)
	if err := perms.AddPermissionsCheckToQueryWithTableAlias(ctx, d.env, q, "i"); err != nil {
		return nil, err
	}
	queryStr, args := q.Build()
	existingRow := d.h.NewQuery(ctx, "invocationdb_group_for_invocation").Raw(queryStr, args...)
	if err := existingRow.Take(ti); err != nil {
		return nil, err
	}
	return ti, nil
}

func (d *InvocationDB) LookupGroupIDFromInvocation(ctx context.Context, invocationID string) (string, error) {
	in := &tables.Invocation{}
	err := d.h.NewQuery(ctx, "invocationdb_groupd_for_invocation").Raw(
		`SELECT group_id FROM "Invocations" WHERE invocation_id = ?`, invocationID,
	).Take(in)
	if err != nil {
		return "", err
	}
	return in.GroupID, nil
}

func (d *InvocationDB) LookupExpiredInvocations(ctx context.Context, cutoffTime time.Time, limit int) ([]*tables.Invocation, error) {
	cutoffUsec := cutoffTime.UnixMicro()
	rq := d.h.NewQuery(ctx, "invocationdb_get_expired_invocations").Raw(
		`SELECT * FROM "Invocations" as i
             WHERE i.created_at_usec < ?
             LIMIT ?`, cutoffUsec, limit)
	return db.ScanAll(rq, &tables.Invocation{})
}

func (d *InvocationDB) FillCounts(ctx context.Context, stat *telpb.TelemetryStat) error {
	counts := d.h.NewQuery(ctx, "invocationdb_get_counts").Raw(`
		SELECT 
			COUNT(DISTINCT invocation_id) as invocation_count,
			COUNT(DISTINCT host) as bazel_host_count,
			COUNT(DISTINCT user) as bazel_user_count
		FROM "Invocations" as i
		WHERE 
			i.created_at_usec >= ? AND
			i.created_at_usec < ?`,
		time.Now().Truncate(24*time.Hour).Add(-24*time.Hour).UnixMicro(),
		time.Now().Truncate(24*time.Hour).UnixMicro())

	if err := counts.Take(stat); err != nil {
		return err
	}
	return nil
}

func (d *InvocationDB) DeleteInvocation(ctx context.Context, invocationID string) error {
	return d.DeleteInvocations(ctx, []string{invocationID})
}

func (d *InvocationDB) DeleteInvocationWithPermsCheck(ctx context.Context, authenticatedUser *interfaces.UserInfo, invocationID string) error {
	return d.h.Transaction(ctx, func(tx interfaces.DB) error {
		var in tables.Invocation
		if err := tx.NewQuery(ctx, "invocationdb_get_invocation_for_delete").Raw(
			`SELECT user_id, group_id, perms FROM "Invocations" WHERE invocation_id = ?`+d.h.SelectForUpdateModifier(),
			invocationID).Take(&in); err != nil {
			if db.IsRecordNotFound(err) {
				return status.NotFoundErrorf("No invocation with id %s exists.", invocationID)
			}
			return err
		}
		if err := perms.AuthorizeWrite(authenticatedUser, getACL(&in)); err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_delete_invocation_with_perms_check").Raw(
			`DELETE FROM "Invocations" WHERE invocation_id = ?`, invocationID).Exec().Error; err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_delete_executions").Raw(
			`DELETE FROM "Executions" WHERE invocation_id = ?`, invocationID).Exec().Error; err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_delete_execution_links").Raw(
			`DELETE FROM "InvocationExecutions" WHERE invocation_id = ?`, invocationID).Exec().Error; err != nil {
			return err
		}
		return nil
	})
}

func (d *InvocationDB) DeleteInvocations(ctx context.Context, invocationIDs []string) error {
	if len(invocationIDs) == 0 {
		return nil
	}
	args := make([]any, len(invocationIDs))
	for i, id := range invocationIDs {
		args[i] = id
	}
	where := ` WHERE invocation_id IN (?` + strings.Repeat(",?", len(args)-1) + `)`
	return d.h.Transaction(ctx, func(tx interfaces.DB) error {
		if err := tx.NewQuery(ctx, "invocationdb_delete_invocations").Raw(
			`DELETE FROM "Invocations"`+where, args...).Exec().Error; err != nil {
			return err
		}
		if err := tx.NewQuery(ctx, "invocationdb_delete_executions").Raw(
			`DELETE FROM "Executions"`+where, args...).Exec().Error; err != nil {
			return err
		}
		return tx.NewQuery(ctx, "invocationdb_delete_execution_links").Raw(
			`DELETE FROM "InvocationExecutions"`+where, args...).Exec().Error
	})
}

func (d *InvocationDB) SetNowFunc(now func() time.Time) {
	d.h.SetNowFunc(now)
}

func (d *InvocationDB) GetInvocationReconnectWindow() time.Duration {
	return invocationReconnectWindow
}

func TableInvocationToProto(i *tables.Invocation) *inpb.Invocation {
	out := &inpb.Invocation{}
	out.InvocationId = i.InvocationID // Required.
	out.Success = i.Success
	out.User = i.User
	out.DurationUsec = i.DurationUsec
	out.Host = i.Host
	out.RepoUrl = i.RepoURL
	out.BranchName = i.BranchName
	out.CommitSha = i.CommitSHA
	out.Role = i.Role
	out.Command = i.Command
	if i.Pattern != "" {
		out.Pattern = strings.Split(i.Pattern, ", ")
	}
	out.ActionCount = i.ActionCount
	// BlobID is not present in output client proto.
	out.InvocationStatus = inspb.InvocationStatus(i.InvocationStatus)
	out.CreatedAtUsec = i.Model.CreatedAtUsec
	out.UpdatedAtUsec = i.Model.UpdatedAtUsec
	if i.Perms&perms.OTHERS_READ > 0 {
		out.ReadPermission = inpb.InvocationPermission_PUBLIC
	} else {
		out.ReadPermission = inpb.InvocationPermission_GROUP
	}
	out.CreatedWithCapabilities = capabilities.FromInt(i.CreatedWithCapabilities)
	out.Acl = perms.ToACLProto(&uidpb.UserId{Id: i.UserID}, i.GroupID, i.Perms)
	out.CacheStats = &capb.CacheStats{
		ActionCacheHits:                   i.ActionCacheHits,
		ActionCacheMisses:                 i.ActionCacheMisses,
		ActionCacheUploads:                i.ActionCacheUploads,
		CasCacheHits:                      i.CasCacheHits,
		CasCacheMisses:                    i.CasCacheMisses,
		CasCacheUploads:                   i.CasCacheUploads,
		TotalDownloadSizeBytes:            i.TotalDownloadSizeBytes,
		TotalDownloadTransferredSizeBytes: i.TotalDownloadTransferredSizeBytes,
		TotalUploadSizeBytes:              i.TotalUploadSizeBytes,
		TotalUploadTransferredSizeBytes:   i.TotalUploadTransferredSizeBytes,
		TotalDownloadUsec:                 i.TotalDownloadUsec,
		TotalUploadUsec:                   i.TotalUploadUsec,
		TotalCachedActionExecUsec:         i.TotalCachedActionExecUsec,
		TotalUncachedActionExecUsec:       i.TotalUncachedActionExecUsec,
		DownloadThroughputBytesPerSecond:  i.DownloadThroughputBytesPerSecond,
		UploadThroughputBytesPerSecond:    i.UploadThroughputBytesPerSecond,
	}
	out.LastChunkId = i.LastChunkId
	if i.LastChunkId != "" {
		out.HasChunkedEventLogs = true
	}
	out.Attempt = i.Attempt
	out.BazelExitCode = i.BazelExitCode
	out.DownloadOutputsOption = inpb.DownloadOutputsOption(i.DownloadOutputsOption)
	out.RemoteExecutionEnabled = i.RemoteExecutionEnabled
	out.UploadLocalResultsEnabled = i.UploadLocalResultsEnabled
	// Don't bother with validation here; just give the user whatever the DB
	// claims the tags are.
	out.Tags, _ = invocation_format.SplitAndTrimAndDedupeTags(i.Tags, false)
	out.ParentRunId = i.ParentRunID
	out.RunId = i.RunID
	out.RunStatus = inspb.OverallStatus(i.RunStatus)
	return out
}
