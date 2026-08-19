// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package automerge

import (
	"sync"
	"testing"
	"time"

	"gitea.dev/models/db"
	issues_model "gitea.dev/models/issues"
	pull_model "gitea.dev/models/pull"
	repo_model "gitea.dev/models/repo"
	"gitea.dev/models/unittest"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/graceful"
	"gitea.dev/modules/queue"
	"gitea.dev/modules/test"
	"gitea.dev/modules/timeutil"
	"gitea.dev/services/automergequeue"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var prepareAutoMergeQueueOnce sync.Once

// prepareAutoMergeQueue sets up the queue once for the package, a delayed retry outlives the test that scheduled it
func prepareAutoMergeQueue(t *testing.T) {
	t.Helper()
	prepareAutoMergeQueueOnce.Do(func() {
		automergequeue.AutoMergeQueue = queue.CreateUniqueQueue(graceful.GetManager().ShutdownContext(), "pr_auto_merge_test",
			func(items ...automergequeue.Item) []automergequeue.Item { return nil })
	})
}

func TestPopulateScheduledMerges(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	prepareAutoMergeQueue(t)
	ctx := t.Context()

	doer := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: 2})
	require.NoError(t, pull_model.ScheduleAutoMerge(ctx, doer, 2, repo_model.MergeStyleMerge, "", false))
	require.NoError(t, pull_model.MarkScheduledMergeFailed(ctx, 2, "boom"))
	require.NoError(t, pull_model.ScheduleAutoMerge(ctx, doer, 3, repo_model.MergeStyleMerge, "", false))
	_, err := db.GetEngine(ctx).Where("pull_id = ?", 3).Cols("created_unix").
		Update(&pull_model.AutoMerge{CreatedUnix: timeutil.TimeStampNow().AddDuration(-recentScheduledMergeAge - time.Hour)})
	require.NoError(t, err)

	populateScheduledMerges(ctx)

	queued, err := automergequeue.AutoMergeQueue.Has(automergequeue.Item{PullID: 2})
	require.NoError(t, err)
	assert.True(t, queued)

	queued, err = automergequeue.AutoMergeQueue.Has(automergequeue.Item{PullID: 3})
	require.NoError(t, err)
	assert.False(t, queued)

	// the failure count is reset, so a scheduled merge that ran out of tries gets them back
	scheduledPRM := unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: 2})
	assert.Equal(t, 0, scheduledPRM.TriedCount)
}

func TestScheduledMergeFailureIsRetried(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	prepareAutoMergeQueue(t)
	defer test.MockVariableValue(&autoMergeRetryDelay, 10*time.Millisecond)()
	ctx := t.Context()

	// the pull request does not exist, so every evaluation of it fails
	const pullID = 9999
	doer := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: 2})
	require.NoError(t, pull_model.ScheduleAutoMerge(ctx, doer, pullID, repo_model.MergeStyleMerge, "", false))

	handlePullRequestAutoMerge(pullID)

	scheduledPRM := unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: pullID})
	assert.Equal(t, 1, scheduledPRM.TriedCount)
	assert.Contains(t, scheduledPRM.LastTryFailureMessage, "GetPullRequestByID")
	assert.NotZero(t, scheduledPRM.LastTryTime)
	assert.Eventually(t, func() bool {
		queued, err := automergequeue.AutoMergeQueue.Has(automergequeue.Item{PullID: pullID})
		return assert.NoError(t, err) && queued
	}, time.Second, 10*time.Millisecond)

	for range autoMergeMaxTries {
		handlePullRequestAutoMerge(pullID)
	}
	scheduledPRM = unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: pullID})
	assert.Equal(t, autoMergeMaxTries, scheduledPRM.TriedCount)
}

func TestScheduledMergeOfClosedPullRequest(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	prepareAutoMergeQueue(t)
	ctx := t.Context()

	pr := unittest.AssertExistsAndLoadBean(t, &issues_model.PullRequest{ID: 2})
	doer := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: 2})
	require.NoError(t, pull_model.ScheduleAutoMerge(ctx, doer, pr.ID, repo_model.MergeStyleMerge, "", false))
	_, err := db.GetEngine(ctx).ID(pr.IssueID).Cols("is_closed").Update(&issues_model.Issue{IsClosed: true})
	require.NoError(t, err)

	handlePullRequestAutoMerge(pr.ID)

	unittest.AssertNotExistsBean(t, &pull_model.AutoMerge{PullID: pr.ID})
}
