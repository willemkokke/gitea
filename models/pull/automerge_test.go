// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package pull_test

import (
	"testing"

	pull_model "gitea.dev/models/pull"
	repo_model "gitea.dev/models/repo"
	"gitea.dev/models/unittest"
	user_model "gitea.dev/models/user"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScheduledMergeFailureCount(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	ctx := t.Context()
	doer := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: 2})
	require.NoError(t, pull_model.ScheduleAutoMerge(ctx, doer, 2, repo_model.MergeStyleMerge, "", false))

	require.NoError(t, pull_model.MarkScheduledMergeFailed(ctx, 2, "first failure"))
	require.NoError(t, pull_model.MarkScheduledMergeFailed(ctx, 2, "second failure"))
	scheduledPRM := unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: 2})
	assert.Equal(t, 2, scheduledPRM.TriedCount)
	assert.Equal(t, "second failure", scheduledPRM.LastTryFailureMessage)

	// an evaluation without error clears the message but keeps the count
	require.NoError(t, pull_model.ClearScheduledMergeFailure(ctx, 2))
	scheduledPRM = unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: 2})
	assert.Equal(t, 2, scheduledPRM.TriedCount)
	assert.Empty(t, scheduledPRM.LastTryFailureMessage)

	require.NoError(t, pull_model.ResetScheduledMergeTriedCount(ctx, 2))
	scheduledPRM = unittest.AssertExistsAndLoadBean(t, &pull_model.AutoMerge{PullID: 2})
	assert.Equal(t, 0, scheduledPRM.TriedCount)
}
