// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package v28

import (
	"context"

	"gitea.dev/modelmigration/base"
	"gitea.dev/modules/timeutil"

	"xorm.io/xorm"
)

type pullAutoMergeV349 struct {
	TriedCount            int                `xorm:"NOT NULL DEFAULT 0"`
	LastTryTime           timeutil.TimeStamp `xorm:"NOT NULL DEFAULT 0"`
	LastTryFailureMessage string             `xorm:"TEXT"`
}

// TableName return database table name for xorm
func (pullAutoMergeV349) TableName() string {
	return "pull_auto_merge"
}

func AddTryColumnsToAutoMerge(_ context.Context, x base.EngineMigration) error {
	_, err := x.SyncWithOptions(xorm.SyncOptions{
		IgnoreConstrains: true,
		IgnoreIndices:    true,
	}, new(pullAutoMergeV349))
	return err
}
