package tasktracker

import "context"

type NullTracker struct {
}

func NewNullTracker() *NullTracker {
	return &NullTracker{}
}

// CreateNewTask - create new task with unique taskKey and userId used by zoodmall-bk
func (nt *NullTracker) CreateNewTask(ctx context.Context, topic string, code string, userId uint64, scope string) (context.Context, error) {
	return context.TODO(), nil
}

// ReportProcessed - update information about processed elements
func (nt *NullTracker) ReportProcessed(ctx context.Context, processed uint64) error {
	return nil
}

// ReportStage - notify about current processing stage, for example prepare_query, loading_data, converting and so.
// additional comment used to add human-readable information
func (nt *NullTracker) ReportStage(ctx context.Context, stage string, description string) error {
	return nil
}

// ReportEstimatedElements - report expected number of elements, for example total rows number
func (nt *NullTracker) ReportEstimatedElements(ctx context.Context, total uint64) error {
	return nil
}

// GetTaskInfo - read task information
func (nt *NullTracker) GetTaskInfo(ctx context.Context, id uint64) (TaskInfo, error) {
	return TaskInfo{}, nil
}

// SetResultUrl - update results url. Direct link to result archive / csv file and so
func (nt *NullTracker) SetResultUrl(ctx context.Context, url string) error {
	return nil
}

func (nt *NullTracker) ExtractTaskId(ctx context.Context) uint64 {
	return 0
}

func (nt *NullTracker) GetIdsByCriteria(ctx context.Context, criteria map[string]interface{}) ([]uint64, error) {
	return nil, nil
}

func (nt *NullTracker) MarkDeleted(ctx context.Context) error {
	return nil
}
