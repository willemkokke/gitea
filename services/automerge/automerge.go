// Copyright 2021 Gitea. All rights reserved.
// SPDX-License-Identifier: MIT

package automerge

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gitea.dev/models/db"
	git_model "gitea.dev/models/git"
	issues_model "gitea.dev/models/issues"
	access_model "gitea.dev/models/perm/access"
	pull_model "gitea.dev/models/pull"
	repo_model "gitea.dev/models/repo"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/git"
	"gitea.dev/modules/graceful"
	"gitea.dev/modules/log"
	"gitea.dev/modules/process"
	"gitea.dev/modules/queue"
	"gitea.dev/modules/timeutil"
	"gitea.dev/services/automergequeue"
	notify_service "gitea.dev/services/notify"
	pull_service "gitea.dev/services/pull"
	repo_service "gitea.dev/services/repository"
)

const (
	autoMergeMaxTries       = 5
	recentScheduledMergeAge = 3 * 24 * time.Hour
)

var autoMergeRetryDelay = 30 * time.Second

// Init runs the task queue to that handles auto merges
func Init() error {
	notify_service.RegisterNotifier(NewNotifier())

	automergequeue.AutoMergeQueue = queue.CreateUniqueQueue(graceful.GetManager().ShutdownContext(), "pr_auto_merge", handler)
	if automergequeue.AutoMergeQueue == nil {
		return errors.New("unable to create pr_auto_merge queue")
	}
	go graceful.GetManager().RunWithCancel(automergequeue.AutoMergeQueue)
	go populateScheduledMerges(graceful.GetManager().ShutdownContext())
	return nil
}

// populateScheduledMerges re-queues the recent scheduled merges, an evaluation can be lost when the server stops
func populateScheduledMerges(ctx context.Context) {
	scheduledPRMs, err := pull_model.GetRecentScheduledMerges(ctx, timeutil.TimeStampNow().AddDuration(-recentScheduledMergeAge))
	if err != nil {
		log.Error("GetRecentScheduledMerges: %v", err)
		return
	}
	for _, scheduledPRM := range scheduledPRMs {
		automergequeue.AddToQueue(ctx, scheduledPRM.PullID)
	}
}

func handler(items ...automergequeue.Item) []automergequeue.Item {
	for _, item := range items {
		if item.PullID != 0 {
			handlePullRequestAutoMerge(item.PullID)
		} else {
			handleRepoCommitAutoMerge(item.RepoID, item.CommitID)
		}
	}
	return nil
}

// ScheduleAutoMerge if schedule is false and no error, pull can be merged directly
func ScheduleAutoMerge(ctx context.Context, doer *user_model.User, pull *issues_model.PullRequest, style repo_model.MergeStyle, message string, deleteBranchAfterMerge bool) (scheduled bool, err error) {
	err = db.WithTx(ctx, func(ctx context.Context) error {
		if err := pull_model.ScheduleAutoMerge(ctx, doer, pull.ID, style, message, deleteBranchAfterMerge); err != nil {
			return err
		}
		_, err = issues_model.CreateAutoMergeComment(ctx, issues_model.CommentTypePRScheduledToAutoMerge, pull, doer)
		return err
	})
	// Old code made "scheduled" to be true after "ScheduleAutoMerge", but it's not right:
	// If the transaction rolls back, then the pull request is not scheduled to auto merge.
	// So we should only set "scheduled" to true if there is no error.
	scheduled = err == nil
	if scheduled {
		log.Trace("Pull request [%d] scheduled for auto merge with style [%s] and message [%s]", pull.ID, style, message)
		automergequeue.StartPRCheckAndAutoMerge(ctx, pull)
	}
	return scheduled, err
}

// RemoveScheduledAutoMerge cancels a previously scheduled pull request
func RemoveScheduledAutoMerge(ctx context.Context, doer *user_model.User, pull *issues_model.PullRequest) error {
	return db.WithTx(ctx, func(ctx context.Context) error {
		if err := pull_model.DeleteScheduledAutoMerge(ctx, pull.ID); err != nil {
			return err
		}

		_, err := issues_model.CreateAutoMergeComment(ctx, issues_model.CommentTypePRUnScheduledToAutoMerge, pull, doer)
		return err
	})
}

// handleRepoCommitAutoMerge queues an automerge check for every pull request whose head is the given commit
func handleRepoCommitAutoMerge(repoID int64, commitID string) {
	ctx, _, finished := process.GetManager().AddContext(graceful.GetManager().HammerContext(),
		fmt.Sprintf("Handle AutoMerge of commit[%s] in repo[%d]", commitID, repoID))
	defer finished()

	repo, err := repo_model.GetRepositoryByID(ctx, repoID)
	if err != nil {
		log.Error("GetRepositoryByID[%d]: %v", repoID, err)
		return
	}

	pulls, err := getPullRequestsByHeadSHA(ctx, commitID, repo, func(pr *issues_model.PullRequest) bool {
		return !pr.HasMerged && pr.IsStatusMergeable()
	})
	if err != nil {
		log.Error("getPullRequestsByHeadSHA[%-v, %s]: %v", repo, commitID, err)
		return
	}

	for _, pr := range pulls {
		automergequeue.AddToQueue(ctx, pr.ID)
	}
}

func getPullRequestsByHeadSHA(ctx context.Context, sha string, repo *repo_model.Repository, filter func(*issues_model.PullRequest) bool) (map[int64]*issues_model.PullRequest, error) {
	gitRepo, err := git.OpenRepository(ctx, repo)
	if err != nil {
		return nil, err
	}
	defer gitRepo.Close()

	refs, err := gitRepo.GetRefsBySha(ctx, sha, "")
	if err != nil {
		return nil, err
	}

	pulls := make(map[int64]*issues_model.PullRequest)

	for _, ref := range refs {
		// Each pull branch starts with refs/pull/ we then go from there to find the index of the pr and then
		// use that to get the pr.
		if strings.HasPrefix(ref, git.PullPrefix) {
			parts := strings.Split(ref[len(git.PullPrefix):], "/")

			// e.g. 'refs/pull/1/head' would be []string{"1", "head"}
			if len(parts) != 2 {
				log.Error("getPullRequestsByHeadSHA found broken pull ref [%s] on repo [%-v]", ref, repo)
				continue
			}

			prIndex, err := strconv.ParseInt(parts[0], 10, 64)
			if err != nil {
				log.Error("getPullRequestsByHeadSHA found broken pull ref [%s] on repo [%-v]", ref, repo)
				continue
			}

			p, err := issues_model.GetPullRequestByIndex(ctx, repo.ID, prIndex)
			if err != nil {
				// If there is no pull request for this branch, we don't try to merge it.
				if issues_model.IsErrPullRequestNotExist(err) {
					continue
				}
				return nil, err
			}

			if filter(p) {
				pulls[p.ID] = p
			}
		}
	}

	return pulls, nil
}

func handlePullRequestAutoMerge(pullID int64) {
	ctx, _, finished := process.GetManager().AddContext(graceful.GetManager().HammerContext(),
		fmt.Sprintf("Handle AutoMerge of PR[%d]", pullID))
	defer finished()

	exists, scheduledPRM, err := pull_model.GetScheduledMergeByPullID(ctx, pullID)
	if err != nil {
		log.Error("GetScheduledMergeByPullID[%d]: %v", pullID, err)
		return
	}
	if !exists || scheduledPRM.TriedCount >= autoMergeMaxTries {
		return
	}

	if err := pull_model.MarkScheduledMergeTried(ctx, pullID); err != nil {
		log.Error("MarkScheduledMergeTried[%d]: %v", pullID, err)
	}

	evalErr := evaluateScheduledMerge(ctx, pullID, scheduledPRM)
	if evalErr == nil {
		if err := pull_model.ClearScheduledMergeFailure(ctx, pullID); err != nil {
			log.Error("ClearScheduledMergeFailure[%d]: %v", pullID, err)
		}
		return
	}

	failureCount := scheduledPRM.TriedCount + 1
	if err := pull_model.MarkScheduledMergeFailed(ctx, pullID, evalErr.Error()); err != nil {
		log.Error("MarkScheduledMergeFailed[%d]: %v", pullID, err)
	}
	if failureCount >= autoMergeMaxTries {
		log.Error("Scheduled auto merge of PR[%d] failed %d times, giving up: %v", pullID, failureCount, evalErr)
		return
	}
	log.Warn("Scheduled auto merge of PR[%d] failed, retrying in %v: %v", pullID, autoMergeRetryDelay, evalErr)
	time.AfterFunc(autoMergeRetryDelay, func() {
		automergequeue.Push(automergequeue.Item{PullID: pullID})
	})
}

// evaluateScheduledMerge merges the pull request if all checks are successful, a returned error is worth retrying
func evaluateScheduledMerge(ctx context.Context, pullID int64, scheduledPRM *pull_model.AutoMerge) error {
	pr, err := issues_model.GetPullRequestByID(ctx, pullID)
	if err != nil {
		return fmt.Errorf("GetPullRequestByID: %w", err)
	}

	if err := pr.LoadIssue(ctx); err != nil {
		return fmt.Errorf("LoadIssue: %w", err)
	}
	if pr.Issue.IsClosed {
		return deleteScheduledMerge(ctx, pr, "the pull request is closed")
	}

	if err := pr.LoadBaseRepo(ctx); err != nil {
		return fmt.Errorf("LoadBaseRepo: %w", err)
	}

	// Get all checks for this pr
	// We get the latest sha commit hash again to handle the case where the check of a previous push
	// did not succeed or was not finished yet.
	if err := pr.LoadHeadRepo(ctx); err != nil {
		return fmt.Errorf("LoadHeadRepo: %w", err)
	}

	switch pr.Flow {
	case issues_model.PullRequestFlowGithub:
		headBranchExist := pr.HeadRepo != nil
		if headBranchExist {
			headBranchExist, _ = git_model.IsBranchExist(ctx, pr.HeadRepo.ID, pr.HeadBranch)
		}
		if !headBranchExist {
			log.Warn("Head branch of auto merge %-v does not exist [HeadRepoID: %d, Branch: %s]", pr, pr.HeadRepoID, pr.HeadBranch)
			return nil
		}
	case issues_model.PullRequestFlowAGit:
		headBranchExist := git.IsReferenceExist(ctx, pr.BaseRepo, pr.GetGitHeadRefName())
		if !headBranchExist {
			log.Warn("Head branch of auto merge %-v does not exist [HeadRepoID: %d, Branch(Agit): %s]", pr, pr.HeadRepoID, pr.HeadBranch)
			return nil
		}
	default:
		return deleteScheduledMerge(ctx, pr, fmt.Sprintf("wrong flow type %d", pr.Flow))
	}

	// Check if all checks succeeded
	pass, err := pull_service.IsPullCommitStatusPass(ctx, pr)
	if err != nil {
		return fmt.Errorf("IsPullCommitStatusPass: %w", err)
	}
	if !pass {
		log.Info("Scheduled auto merge %-v has unsuccessful status checks", pr)
		return nil
	}

	// Merge if all checks succeeded
	doer, err := user_model.GetUserByID(ctx, scheduledPRM.DoerID)
	if err != nil {
		return fmt.Errorf("GetUserByID[%d]: %w", scheduledPRM.DoerID, err)
	}

	perm, err := access_model.GetDoerRepoPermission(ctx, pr.BaseRepo, doer)
	if err != nil {
		return fmt.Errorf("GetDoerRepoPermission: %w", err)
	}

	if err := pull_service.CheckPullMergeable(ctx, doer, &perm, pr, pull_service.MergeCheckTypeGeneral, scheduledPRM.MergeStyle, false); err != nil {
		if errors.Is(err, pull_service.ErrNotReadyToMerge) {
			log.Info("Scheduled auto merge %-v is not ready to merge: %v", pr, err)
			return nil
		}
		return fmt.Errorf("CheckPullMergeable: %w", err)
	}

	if err := pull_service.Merge(ctx, pr, doer, scheduledPRM.MergeStyle, "", scheduledPRM.Message, true); err != nil {
		// FIXME: the failure is recorded on the automerge record, but it is not displayed on the pull request page
		return fmt.Errorf("Merge: %w", err)
	}

	deleteBranchAfterMerge, err := pull_service.ShouldDeleteBranchAfterMerge(ctx, &scheduledPRM.DeleteBranchAfterMerge, pr.BaseRepo, pr)
	if err != nil {
		return fmt.Errorf("ShouldDeleteBranchAfterMerge: %w", err)
	}
	if deleteBranchAfterMerge {
		if err := repo_service.DeleteBranchAfterMerge(ctx, doer, pr.ID, nil); err != nil {
			return fmt.Errorf("DeleteBranchAfterMerge: %w", err)
		}
	}
	return nil
}

func deleteScheduledMerge(ctx context.Context, pr *issues_model.PullRequest, reason string) error {
	log.Warn("Scheduled auto merge %-v is removed: %s", pr, reason)
	if err := pull_model.DeleteScheduledAutoMerge(ctx, pr.ID); err != nil && !db.IsErrNotExist(err) {
		return fmt.Errorf("DeleteScheduledAutoMerge: %w", err)
	}
	return nil
}
