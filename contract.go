package tasktracker

import (
	"context"
	"time"
)

const ScopeBO = `BO`
const ScopeSBO = `SBO`
const ScopeMBO = `MBO`

type TaskInfo struct {
	Id          uint64
	Code        string
	UserId      uint64
	Processed   uint64
	Topic       string
	Total       uint64
	Stage       string
	Description string
	ResultUrl   string
	UpdatedAt   time.Time
	CreatedAt   time.Time

	// staging change time in unix milliseconds
	StageUpdatedAt uint64
}

const (
	CreatedFrom   = `createdFrom`
	UpdatedBefore = `updatedAgo`
	HasResults    = `hasResults`
	IsDeleted     = `isDeleted`
)

type Tracker interface {
	// CreateNewTask - create new task with unique taskKey and userId used by zoodmall-bk
	CreateNewTask(ctx context.Context, topic string, code string, userId uint64, scope string) (context.Context, error)

	// ReportProcessed - update information about processed elements
	ReportProcessed(ctx context.Context, processed uint64) error

	// ReportStage - notify about current processing stage, for example prepare_query, loading_data, converting and so.
	// additional comment used to add human-readable information
	ReportStage(ctx context.Context, stage string, description string) error

	// ReportEstimatedElements - report expected number of elements, for example total rows number
	ReportEstimatedElements(ctx context.Context, total uint64) error

	// GetTaskInfo - read task information
	GetTaskInfo(ctx context.Context, id uint64) (TaskInfo, error)

	// SetResultUrl - update results url. Direct link to result archive / csv file and so
	SetResultUrl(ctx context.Context, url string) error

	// ExtractTaskId - extract task ID from context
	ExtractTaskId(ctx context.Context) uint64

	// GetIdsByCriteria - return list of ID's by specific criteria
	GetIdsByCriteria(ctx context.Context, criteria map[string]interface{}) ([]uint64, error)

	// MarkDeleted - mark task as deleted, drop resultUrl and update deletedAt flag
	MarkDeleted(ctx context.Context) error
}
