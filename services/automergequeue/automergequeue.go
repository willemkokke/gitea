// Copyright 2025 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package automergequeue

import (
	"context"
	"errors"

	issues_model "gitea.dev/models/issues"
	pull_model "gitea.dev/models/pull"
	"gitea.dev/modules/log"
	"gitea.dev/modules/queue"
)

// Item is a queue item, either a known pull request, or a repository commit whose pull requests still need to be found
type Item struct {
	PullID   int64  `json:"pull_id,omitempty"`
	RepoID   int64  `json:"repo_id,omitempty"`
	CommitID string `json:"commit_id,omitempty"`
}

var AutoMergeQueue *queue.WorkerPoolQueue[Item]

// Push adds an item to the queue, it does not reset the failure count of a scheduled merge
func Push(item Item) {
	if err := AutoMergeQueue.Push(item); err != nil && !errors.Is(err, queue.ErrAlreadyInQueue) {
		log.Error("Error adding %+v to the automerge queue: %v", item, err)
	}
}

var AddToQueue = func(ctx context.Context, pullID int64) {
	log.Trace("Adding pullID: %d to the automerge queue", pullID)
	if err := pull_model.ResetScheduledMergeTriedCount(ctx, pullID); err != nil {
		log.Error("ResetScheduledMergeTriedCount[%d]: %v", pullID, err)
	}
	Push(Item{PullID: pullID})
}

// StartPRCheckAndAutoMerge start an automerge check and auto merge task for a pull request
func StartPRCheckAndAutoMerge(ctx context.Context, pull *issues_model.PullRequest) {
	if pull == nil || pull.HasMerged || !pull.IsStatusMergeable() {
		return
	}
	AddToQueue(ctx, pull.ID)
}

// StartPRCheckAndAutoMergeBySHA start an automerge check and auto merge task for all pull requests of a repository and SHA
func StartPRCheckAndAutoMergeBySHA(repoID int64, commitID string) {
	log.Trace("Adding repoID: %d commitID: %s to the automerge queue", repoID, commitID)
	Push(Item{RepoID: repoID, CommitID: commitID})
}
